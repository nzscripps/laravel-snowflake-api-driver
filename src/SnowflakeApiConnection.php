<?php

namespace LaravelSnowflakeApi;

use Closure;
use Exception;
use Illuminate\Database\Connection;
use Illuminate\Database\Query\Grammars\Grammar as QueryGrammarContract;
use Illuminate\Database\Query\Processors\Processor;
use Illuminate\Database\Schema\Grammars\Grammar as SchemaGrammarContract;
use Illuminate\Support\Facades\Log;
use InvalidArgumentException;
use LaravelSnowflakeApi\Exceptions\StatementOutcomeUnknownException;
use LaravelSnowflakeApi\Flavours\Snowflake\Grammars\QueryGrammar;
use LaravelSnowflakeApi\Flavours\Snowflake\Grammars\SchemaGrammar;
use LaravelSnowflakeApi\Flavours\Snowflake\Processor as SnowflakeProcessor;
use LaravelSnowflakeApi\Flavours\Snowflake\SnowflakeQueryBuilder;
use LaravelSnowflakeApi\Services\CaseInsensitiveRow;
use LaravelSnowflakeApi\Services\DmlResult;
use LaravelSnowflakeApi\Services\SnowflakeService;
use LaravelSnowflakeApi\Services\ThreadSafeTokenProvider;
use LaravelSnowflakeApi\Support\SnowflakeStringLiteral;
use LaravelSnowflakeApi\Traits\DebugLogging;
use PDO;
use Throwable;

class SnowflakeApiConnection extends Connection
{
    use DebugLogging;

    /**
     * @var SnowflakeService
     */
    protected $snowflakeService;

    /**
     * Create a new database connection instance.
     *
     * @param  mixed  $pdo
     * @param  string  $database
     * @param  string  $tablePrefix
     * @return void
     */
    public function __construct($pdo, $database = '', $tablePrefix = '', array $config = [])
    {
        $this->debugLog('SnowflakeApiConnection: Initializing with config', [
            'database' => $database,
            'prefix' => $tablePrefix,
            'config_keys' => array_keys($config),
        ]);

        try {
            parent::__construct($pdo, $database, $tablePrefix, $config);

            // Mask sensitive data for logging
            $logConfig = $config;
            if (isset($logConfig['private_key'])) {
                $logConfig['private_key'] = 'REDACTED';
            }
            if (isset($logConfig['private_key_passphrase'])) {
                $logConfig['private_key_passphrase'] = 'REDACTED';
            }
            if (isset($logConfig['password'])) {
                $logConfig['password'] = 'REDACTED';
            }

            $this->debugLog('SnowflakeApiConnection: Creating SnowflakeService with configuration', $logConfig);

            // Instantiate the SnowflakeService
            $this->snowflakeService = new SnowflakeService(
                $config['host'] ?? '',
                $config['account'] ?? '',
                $config['username'] ?? '',
                $config['public_key'] ?? '',
                $config['private_key'] ?? '',
                $config['private_key_passphrase'] ?? '',
                $config['warehouse'] ?? '',
                $config['database'] ?? $database,
                $config['schema'] ?? '',
                $config['timeout'] ?? 30,
                $config['cache_driver'] ?? null,
                (int) ($config['partition_concurrency'] ?? 4)
            );

            $this->debugLog('SnowflakeApiConnection: SnowflakeService created successfully');

            // Test the connection
            try {
                $this->snowflakeService->testConnection();
                $this->debugLog('SnowflakeApiConnection: Connection test successful');
            } catch (Exception $e) {
                Log::error('SnowflakeApiConnection: Connection test failed', [
                    'error' => $e->getMessage(),
                    'trace' => $e->getTraceAsString(),
                ]);
                throw $e;
            }
        } catch (Exception $e) {
            Log::error('SnowflakeApiConnection: Error initializing connection', [
                'error' => $e->getMessage(),
                'trace' => $e->getTraceAsString(),
            ]);
            throw $e;
        }
    }

    /**
     * Get the default query grammar instance.
     *
     * @return \Illuminate\Database\Grammar
     */
    protected function getDefaultQueryGrammar(): QueryGrammarContract
    {
        $this->debugLog('SnowflakeApiConnection: Getting default query grammar');

        // Get from container if app exists, otherwise create directly
        if (function_exists('app') && app()->bound(QueryGrammar::class)) {
            $grammar = app(QueryGrammar::class);
        } else {
            $grammar = new QueryGrammar;
        }

        // Set the connection and table prefix
        $grammar->setConnection($this);
        $grammar->setTablePrefix($this->tablePrefix);

        return $grammar;
    }

    /**
     * Get the default schema grammar instance.
     *
     * @return \Illuminate\Database\Grammar
     */
    protected function getDefaultSchemaGrammar(): SchemaGrammarContract
    {
        $this->debugLog('SnowflakeApiConnection: Getting default schema grammar');

        // Get from container if app exists, otherwise create directly
        if (function_exists('app') && app()->bound(SchemaGrammar::class)) {
            $grammar = app(SchemaGrammar::class);
        } else {
            $grammar = new SchemaGrammar;
        }

        // Set the connection and table prefix
        $grammar->setConnection($this);
        $grammar->setTablePrefix($this->tablePrefix);

        return $grammar;
    }

    /**
     * Get the default post processor instance.
     */
    protected function getDefaultPostProcessor(): Processor
    {
        $this->debugLog('SnowflakeApiConnection: Getting default post processor');

        return new SnowflakeProcessor;
    }

    /**
     * Get a new query builder instance.
     *
     * Returns a SnowflakeQueryBuilder that properly handles exists() and
     * aggregate() with CaseInsensitiveRow results.
     */
    public function query()
    {
        return new SnowflakeQueryBuilder(
            $this, $this->getQueryGrammar(), $this->getPostProcessor()
        );
    }

    /**
     * Run a select statement against the database.
     *
     * @param  string  $query
     * @param  array  $bindings
     * @param  bool  $useReadPdo
     * @param  array  $fetchUsing  PDO fetch options. The REST driver requires an empty array.
     */
    public function select($query, $bindings = [], $useReadPdo = true, array $fetchUsing = []): array
    {
        if ($fetchUsing !== []) {
            throw new InvalidArgumentException('PDO fetch modes are unavailable for the Snowflake REST API driver.');
        }

        $this->debugLog('SnowflakeApiConnection: Executing select query', [
            'query' => $query,
            'bindings_count' => count($bindings),
            'useReadPdo' => $useReadPdo,
        ]);

        return $this->run($query, $bindings, function ($query, $bindings) {
            if ($this->pretending()) {
                $this->debugLog('SnowflakeApiConnection: Pretending to run query');

                return [];
            }

            try {
                // Execute query using the Snowflake API Service
                $this->debugLog('SnowflakeApiConnection: Preparing query for execution');
                $statement = $this->prepareQuery($query, $bindings);

                $this->debugLog('SnowflakeApiConnection: Executing query via SnowflakeService', [
                    'prepared_query' => $statement,
                ]);

                $objects = $this->snowflakeService->executeQueryMapped(
                    $statement,
                    static fn (array $row): CaseInsensitiveRow => new CaseInsensitiveRow($row)
                );

                $this->debugLog('SnowflakeApiConnection: Query executed successfully', [
                    'result_count' => count($objects),
                ]);

                // Always return CaseInsensitiveRow objects for Laravel compatibility.
                // Snowflake returns UPPERCASE keys but controllers use mixed-case
                // property names (Order_Number, order_number, etc.).
                // CaseInsensitiveRow resolves any casing via __get magic method.
                //
                // To get raw associative arrays instead, use:
                //   DB::connection('snowflake_api')->select(...) and call ->toArray() on each row
                return $objects;
            } catch (Exception $e) {
                Log::error('SnowflakeApiConnection: Error executing select query', [
                    'query' => $statement ?? $query,
                    'error' => $e->getMessage(),
                    'trace' => $e->getTraceAsString(),
                ]);
                throw $e;
            }
        });
    }

    /**
     * Run a select statement and lazily yield rows.
     *
     * This mirrors Laravel's cursor contract while preserving the driver's
     * case-insensitive row objects. It avoids loading every Snowflake result
     * partition into memory before the caller can start processing rows.
     */
    public function cursor($query, $bindings = [], $useReadPdo = true, array $fetchUsing = [])
    {
        if ($fetchUsing !== []) {
            throw new InvalidArgumentException('PDO fetch modes are unavailable for the Snowflake REST API driver.');
        }

        $this->debugLog('SnowflakeApiConnection: Executing cursor query', [
            'query' => $query,
            'bindings_count' => count($bindings),
            'useReadPdo' => $useReadPdo,
        ]);

        return $this->run($query, $bindings, function ($query, $bindings) {
            if ($this->pretending()) {
                return (function () {
                    if (false) {
                        yield null;
                    }
                })();
            }

            $statement = $this->prepareQuery($query, $bindings);
            $rows = $this->snowflakeService->cursor($statement);

            return (function () use ($rows) {
                foreach ($rows as $row) {
                    yield new CaseInsensitiveRow($row);
                }
            })();
        });
    }

    /**
     * Prepare the query for execution.
     *
     * @param  string  $query
     * @return string
     */
    private function prepareQuery($query, array $bindings = [])
    {
        $this->debugLog('SnowflakeApiConnection: Preparing query', [
            'original_query' => $query,
            'bindings_count' => count($bindings),
        ]);

        try {
            $query = $this->replaceBindings($query, $bindings);

            $this->debugLog('SnowflakeApiConnection: Query prepared successfully', [
                'prepared_query' => $query,
            ]);

            return $query;
        } catch (Exception $e) {
            Log::error('SnowflakeApiConnection: Error preparing query', [
                'query' => $query,
                'error' => $e->getMessage(),
                'trace' => $e->getTraceAsString(),
            ]);
            throw $e;
        }
    }

    /**
     * Replace the `?` placeholders with the bindings, formatted as literals.
     *
     * Snowflake's SQL API receives finished SQL text, so placeholders are
     * filled here. Only a `?` that is SQL syntax is a placeholder: one inside
     * a string constant, a quoted identifier or a comment is text. Taking it
     * for a placeholder would shift every later binding, and the shifted value
     * would land outside quotes as SQL text.
     *
     * compileInsert()/compileUpsert() inline every value yet Laravel still
     * passes the values as bindings, so a statement without placeholders is
     * sent unchanged. Otherwise every placeholder needs exactly one binding.
     *
     * @param  string  $query
     * @return string
     */
    private function replaceBindings($query, array $bindings = [])
    {
        if (empty($bindings)) {
            return $query;
        }

        $positions = $this->placeholderPositions($query);

        if ($positions === []) {
            return $query;
        }

        if (count($positions) !== count($bindings)) {
            throw new InvalidArgumentException(sprintf(
                'Snowflake statement has %d placeholder(s) but %d binding(s).',
                count($positions),
                count($bindings),
            ));
        }

        // Dates become strings in the grammar's format, as PDO connections do.
        $bindings = array_values($this->prepareBindings($bindings));
        $prepared = '';
        $previous = 0;
        foreach ($positions as $i => $position) {
            $prepared .= substr($query, $previous, $position - $previous).$this->formatBinding($bindings[$i]);
            $previous = $position + 1;
        }

        return $prepared.substr($query, $previous);
    }

    /**
     * Byte offsets of the `?` placeholders in $query.
     *
     * Skips single-quoted string constants (with their '' and backslash
     * escapes), $$-quoted string constants, double-quoted and unquoted
     * identifiers, and --, // and block comments. Every delimiter is ASCII,
     * so scanning bytes is safe for UTF-8 text.
     *
     * @return array<int, int>
     */
    private function placeholderPositions(string $query): array
    {
        $positions = [];
        $length = strlen($query);

        for ($i = 0; $i < $length; $i++) {
            $char = $query[$i];
            $pair = substr($query, $i, 2);

            if ($char === '?') {
                $positions[] = $i;
            } elseif ($char === "'") {
                for ($i++; $i < $length; $i++) {
                    if ($query[$i] === '\\') {
                        $i++;
                    } elseif ($query[$i] === "'") {
                        if (($query[$i + 1] ?? '') !== "'") {
                            break;
                        }
                        $i++;
                    }
                }
            } elseif ($char === '"') {
                // A doubled "" closes and reopens, which skips the same text.
                $i = $this->offsetAfter($query, '"', $i + 1) - 1;
            } elseif ($this->isIdentifierByte($char) && ! ctype_digit($char) && $char !== '$') {
                // Unquoted identifiers may contain `$`, so the `$$` in
                // `amount$$usd` does not open a dollar-quoted string.
                while ($i + 1 < $length && $this->isIdentifierByte($query[$i + 1])) {
                    $i++;
                }
            } elseif ($pair === '$$') {
                $i = $this->offsetAfter($query, '$$', $i + 2) - 1;
            } elseif ($pair === '--' || $pair === '//') {
                $i = $this->offsetAfter($query, "\n", $i + 2) - 1;
            } elseif ($pair === '/*') {
                $i = $this->offsetAfter($query, '*/', $i + 2) - 1;
            }
        }

        return $positions;
    }

    /**
     * A byte that can continue an unquoted identifier: letter, digit, `_`,
     * `$`, or part of a multibyte UTF-8 character.
     */
    private function isIdentifierByte(string $byte): bool
    {
        return ctype_alnum($byte) || $byte === '_' || $byte === '$' || ord($byte) >= 0x80;
    }

    /**
     * Offset just past the next $needle at or after $offset, or the end of
     * $haystack when it is unterminated.
     */
    private function offsetAfter(string $haystack, string $needle, int $offset): int
    {
        $position = strpos($haystack, $needle, min($offset, strlen($haystack)));

        return $position === false ? strlen($haystack) : $position + strlen($needle);
    }

    private function formatBinding($value): string
    {
        if (is_string($value)) {
            return SnowflakeStringLiteral::quote($value);
        }
        if (is_bool($value)) {
            return $value ? '1' : '0';
        }
        if (is_int($value) || is_float($value)) {
            return (string) $value;
        }
        if (is_null($value)) {
            return 'NULL';
        }
        if (is_object($value) && method_exists($value, '__toString')) {
            return SnowflakeStringLiteral::quote((string) $value);
        }

        throw new InvalidArgumentException(sprintf(
            'Snowflake bindings must be strings, numbers, booleans, null, dates or objects with __toString(); got %s.',
            is_object($value) ? get_class($value) : gettype($value)
        ));
    }

    /**
     * Execute a statement and return the number of affected rows.
     *
     * @param  string  $query
     * @param  array  $bindings
     * @return int
     */
    public function statement($query, $bindings = []): bool
    {
        $this->debugLog('SnowflakeApiConnection: Executing statement', [
            'query' => $query,
            'bindings_count' => count($bindings),
        ]);

        return $this->run($query, $bindings, function ($query, $bindings) {
            if ($this->pretending()) {
                $this->debugLog('SnowflakeApiConnection: Pretending to run statement');

                return true;
            }

            try {
                $statement = $this->prepareQuery($query, $bindings);

                $this->debugLog('SnowflakeApiConnection: Executing statement via SnowflakeService', [
                    'prepared_query' => $statement,
                ]);

                $result = $this->snowflakeService->ExecuteQuery($statement);

                $count = $result->count();

                $this->debugLog('SnowflakeApiConnection: Statement executed successfully', [
                    'affected_rows' => $count,
                ]);

                return $count >= 0;
            } catch (Exception $e) {
                Log::error('SnowflakeApiConnection: Error executing statement', [
                    'query' => $statement ?? $query,
                    'error' => $e->getMessage(),
                    'trace' => $e->getTraceAsString(),
                ]);
                throw $e;
            }
        });
    }

    /**
     * Run an insert statement against the database.
     *
     * @param  string  $query
     * @param  array  $bindings
     */
    public function insert($query, $bindings = []): bool
    {
        $this->debugLog('SnowflakeApiConnection: Executing insert statement', [
            'query' => $query,
            'bindings_count' => count($bindings),
        ]);

        try {
            $result = $this->statement($query, $bindings) > 0;

            $this->debugLog('SnowflakeApiConnection: Insert statement executed', [
                'result' => $result,
            ]);

            return $result;
        } catch (Exception $e) {
            Log::error('SnowflakeApiConnection: Error executing insert statement', [
                'query' => $query,
                'error' => $e->getMessage(),
                'trace' => $e->getTraceAsString(),
            ]);
            throw $e;
        }
    }

    /**
     * Run an insert statement with explicit column names
     *
     * @param  string  $table
     */
    public function insertWithColumns($table, array $columns, array $values): bool
    {
        $this->debugLog('SnowflakeApiConnection: Executing insert with explicit columns', [
            'table' => $table,
            'columns' => $columns,
            'values_count' => count($values),
        ]);

        if (empty($values)) {
            $this->debugLog('SnowflakeApiConnection: No values to insert, returning early');

            return true;
        }

        // Create a new query builder for the insert
        $query = $this->table($table);

        // Set the columns property which will be used by the QueryGrammar
        $query->columns = $columns;

        // If the values use numeric keys, normalize them to ensure correct order
        $firstRow = reset($values);
        if (is_array($firstRow) && $this->hasNumericKeys($firstRow)) {
            $this->debugLog('SnowflakeApiConnection: Normalizing values with numeric keys');
            $values = array_map(function ($row) {
                // Make sure we're dealing with array values to avoid offset issues
                return is_array($row) ? array_values($row) : [$row];
            }, $values);
        }

        // Insert the values
        try {
            return $query->insert($values);
        } catch (Exception $e) {
            Log::error('SnowflakeApiConnection: Error executing insert with columns', [
                'table' => $table,
                'columns' => $columns,
                'error' => $e->getMessage(),
                'trace' => $e->getTraceAsString(),
            ]);
            throw $e;
        }
    }

    /**
     * Check if an array has numeric keys
     *
     * @return bool
     */
    protected function hasNumericKeys(array $array)
    {
        $keys = array_keys($array);

        return count(array_filter($keys, 'is_numeric')) === count($keys);
    }

    /**
     * Run an update statement against the database.
     *
     * @param  string  $query
     * @param  array  $bindings
     */
    public function update($query, $bindings = []): int
    {
        $this->debugLog('SnowflakeApiConnection: Executing update statement', [
            'query' => $query,
            'bindings_count' => count($bindings),
        ]);

        try {
            $result = $this->statement($query, $bindings);

            $this->debugLog('SnowflakeApiConnection: Update statement executed', [
                'affected_rows' => $result,
            ]);

            return $result;
        } catch (Exception $e) {
            Log::error('SnowflakeApiConnection: Error executing update statement', [
                'query' => $query,
                'error' => $e->getMessage(),
                'trace' => $e->getTraceAsString(),
            ]);
            throw $e;
        }
    }

    /**
     * Run a delete statement against the database.
     *
     * @param  string  $query
     * @param  array  $bindings
     */
    public function delete($query, $bindings = []): int
    {
        $this->debugLog('SnowflakeApiConnection: Executing delete statement', [
            'query' => $query,
            'bindings_count' => count($bindings),
        ]);

        try {
            $result = $this->statement($query, $bindings);

            $this->debugLog('SnowflakeApiConnection: Delete statement executed', [
                'affected_rows' => $result,
            ]);

            return $result;
        } catch (Exception $e) {
            Log::error('SnowflakeApiConnection: Error executing delete statement', [
                'query' => $query,
                'error' => $e->getMessage(),
                'trace' => $e->getTraceAsString(),
            ]);
            throw $e;
        }
    }

    /**
     * Run a DML statement (INSERT/UPDATE/DELETE/MERGE) and return the number
     * of rows it changed, using Snowflake's own reported counts — this
     * driver has no PDO statement handle to read a row count from.
     *
     * Unlike statement()/update()/delete() (unchanged, and still reporting
     * only "the request completed"), this can throw
     * {@see StatementOutcomeUnknownException} (wrapped by Laravel in a
     * QueryException) when the statement's outcome could not be confirmed.
     * Callers making a conditional write (e.g. an optimistic-concurrency
     * `UPDATE ... WHERE WRITE_VERSION = ?`) must treat that as "may have
     * committed" and re-check state — never as a guaranteed no-op.
     *
     * @param  string  $query
     * @param  array  $bindings
     *
     * @throws StatementOutcomeUnknownException
     */
    public function affectingStatement($query, $bindings = []): int
    {
        $this->debugLog('SnowflakeApiConnection: Executing affecting statement', [
            'query' => $query,
            'bindings_count' => count($bindings),
        ]);

        return $this->run($query, $bindings, function ($query, $bindings) {
            if ($this->pretending()) {
                $this->debugLog('SnowflakeApiConnection: Pretending to run affecting statement');

                return 0;
            }

            return $this->executeDmlStatement($query, $bindings)->affectedRows();
        });
    }

    /**
     * Run a DML statement (INSERT/UPDATE/DELETE/MERGE) and return the full
     * per-operation row counts Snowflake reports, rather than just the sum
     * affectingStatement() returns.
     *
     * Same path as affectingStatement() (same pretending()/binding handling,
     * same {@see StatementOutcomeUnknownException} contract) — the two share
     * a single execution core so each still passes through exactly one
     * $this->run() layer; see executeDmlStatement().
     *
     * @param  string  $query
     * @param  array  $bindings
     *
     * @throws StatementOutcomeUnknownException
     */
    public function dmlStatement($query, $bindings = []): DmlResult
    {
        $this->debugLog('SnowflakeApiConnection: Executing DML statement', [
            'query' => $query,
            'bindings_count' => count($bindings),
        ]);

        return $this->run($query, $bindings, function ($query, $bindings) {
            if ($this->pretending()) {
                $this->debugLog('SnowflakeApiConnection: Pretending to run DML statement');

                return new DmlResult(0, 0, 0);
            }

            return $this->executeDmlStatement($query, $bindings);
        });
    }

    /**
     * Shared DML execution core for affectingStatement()/dmlStatement().
     *
     * Deliberately NOT wrapped in $this->run() itself — both public methods
     * already provide their own single run()/QueryException layer, and
     * calling one from the other here would nest a second QueryException
     * around the first, so a StatementOutcomeUnknownException would no
     * longer be exactly one level down via getPrevious().
     *
     * @param  string  $query
     */
    private function executeDmlStatement($query, array $bindings): DmlResult
    {
        try {
            $statement = $this->prepareQuery($query, $bindings);

            $this->debugLog('SnowflakeApiConnection: Executing DML statement via SnowflakeService', [
                'prepared_query' => $statement,
            ]);

            $result = $this->snowflakeService->executeDml($statement);

            $this->debugLog('SnowflakeApiConnection: DML statement executed successfully', [
                'inserted' => $result->getInserted(),
                'updated' => $result->getUpdated(),
                'deleted' => $result->getDeleted(),
            ]);

            return $result;
        } catch (Exception $e) {
            Log::error('SnowflakeApiConnection: Error executing DML statement', [
                'query' => $statement ?? $query,
                'error' => $e->getMessage(),
                'trace' => $e->getTraceAsString(),
            ]);
            throw $e;
        }
    }

    /**
     * Get the SnowflakeService instance.
     */
    public function getSnowflakeService(): SnowflakeService
    {
        return $this->snowflakeService;
    }

    /**
     * A copy of this connection whose statements carry a statement timeout and/or query tag.
     *
     * Use it in place of `ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS` / `QUERY_TAG`, which
     * last only for their own SQL API request: see
     * {@see SnowflakeService::withStatementOptions()}. Run the statements, and build the
     * queries, on the returned connection; this one is left unchanged, so there is nothing to
     * unset afterwards. The copy shares this connection's query grammar, which only reads the
     * table prefix and quoting rules, both the same for the two.
     *
     * @throws \InvalidArgumentException For a value the SQL API would refuse or read differently
     */
    public function withStatementOptions(?int $timeoutSeconds = null, ?string $queryTag = null): static
    {
        $connection = clone $this;
        $connection->snowflakeService = $this->snowflakeService->withStatementOptions($timeoutSeconds, $queryTag);
        // Connection::__clone() installs fresh default grammars, which would drop an
        // override such as QueryGrammar::setQuoteIdentifiers(); keep this connection's.
        $connection->queryGrammar = $this->queryGrammar;
        $connection->schemaGrammar = $this->schemaGrammar;

        return $connection;
    }

    /**
     * Release per-request transient state held by this connection.
     *
     * Forwards to {@see SnowflakeService::resetForLongRunningRequest()} (drops the
     * cached HttpClient and curl handles) and flushes the in-process JWT memo via
     * {@see ThreadSafeTokenProvider::flushStaticCache()}. Call this from any
     * long-running worker boundary (Octane RequestTerminated, queue worker loop,
     * FrankenPHP request end) to avoid file-descriptor and connection pile-up.
     */
    public function resetForLongRunningRequest(): void
    {
        $this->snowflakeService->resetForLongRunningRequest();
        ThreadSafeTokenProvider::flushStaticCache();
    }

    /**
     * Start a new database transaction.
     *
     * @throws \Exception
     */
    public function beginTransaction(): void
    {
        $this->debugLog('SnowflakeApiConnection: Beginning transaction', [
            'current_level' => $this->transactions,
            'new_level' => $this->transactions + 1,
        ]);

        // Increment transaction count
        $this->transactions++;

        $this->fireConnectionEvent('beganTransaction');

        $this->debugLog('SnowflakeApiConnection: Transaction level incremented', [
            'transaction_level' => $this->transactions,
        ]);

        // Note: No actual "BEGIN TRANSACTION" sent via API here.
        // Transaction handling is simulated locally.
    }

    /**
     * Commit the active database transaction.
     */
    public function commit(): void
    {
        $this->debugLog('SnowflakeApiConnection: Committing transaction', [
            'transaction_level' => $this->transactions,
        ]);

        if ($this->transactions == 1) {
            $this->fireConnectionEvent('committing');
        }

        // Decrement transaction count
        $this->transactions = max(0, $this->transactions - 1);

        $this->fireConnectionEvent('committed');

        $this->debugLog('SnowflakeApiConnection: Transaction committed, level decremented', [
            'transaction_level' => $this->transactions,
        ]);

        // Note: No actual "COMMIT" sent via API here.
    }

    /**
     * Rollback the active database transaction.
     *
     * @param  int|null  $toLevel
     *
     * @throws \Exception
     */
    public function rollBack($toLevel = null): void
    {
        // We allow developers to rollback to a certain transaction level. We will verify
        // that this given transaction level is valid before attempting to rollback to
        // that level. If it's not we will just return out and not attempt anything.
        $toLevel = is_null($toLevel)
                    ? $this->transactions - 1
                    : $toLevel;

        if ($toLevel < 0 || $toLevel >= $this->transactions) {
            return;
        }

        $this->debugLog('SnowflakeApiConnection: Rolling back transaction', [
            'from_level' => $this->transactions,
            'to_level' => $toLevel,
        ]);

        // Set the transaction level back to the given level
        $this->transactions = $toLevel;

        $this->fireConnectionEvent('rollingBack');

        $this->debugLog('SnowflakeApiConnection: Rollback processed, transaction level set', [
            'transaction_level' => $this->transactions,
        ]);

        // Note: No actual "ROLLBACK" sent via API here.
        // This simulation assumes any API calls made within the "transaction"
        // are either atomic or the application handles compensation logic.
    }

    /**
     * Perform a rollback within the database - in the case of Snowflake API, we don't have
     * direct transaction control through the API.
     *
     * @param  int  $toLevel
     */
    protected function performRollBack($toLevel): void
    {
        $this->debugLog('SnowflakeApiConnection: Performing simulated rollback (no API call)', [
            'to_level' => $toLevel,
        ]);

        // No actual rollback is performed directly since Snowflake API
        // doesn't provide direct transaction control
    }

    /**
     * Get the PDO connection - overriding to prevent transaction-related errors.
     * The parent Connection class tries to use PDO methods on our $pdo property
     * for transaction management which won't work with an API-based connection.
     *
     * @return mixed
     */
    public function getPdo()
    {
        // We don't have a real PDO instance, but Laravel's transaction
        // management relies on calling PDO methods on this object
        return $this;
    }

    /**
     * For compatibility with PDO methods called by Laravel's transaction management,
     * implement a mock inTransaction method that uses our own transaction counter
     */
    public function inTransaction(): bool
    {
        return $this->transactions > 0;
    }

    /**
     * Get the current transaction level.
     * Added for compatibility with newer Laravel versions.
     */
    public function transactionLevel(): int
    {
        return $this->transactions;
    }

    /**
     * Execute a Closure within a transaction.
     * Override to ensure our simulated transaction logic is used.
     *
     * @param  int  $attempts
     *
     * @throws \Throwable
     */
    public function transaction(Closure $callback, $attempts = 1): mixed
    {
        for ($a = 1; $a <= $attempts; $a++) {
            $this->beginTransaction();

            // We'll catch all exceptions triggering a rollback callback. Then we will
            // analyze the types of exceptions thrown and decide whether or not to
            // try the transaction again. We'll retry the transaction on deadlocks.
            try {
                $result = $callback($this);

                $this->commit();
            }

            // If we catch an exception we will roll back the transaction Closure's actions
            // and throw the exception again. We will catch any exception here so we
            // can ensure that the transaction is rolled back before any exception.
            catch (Throwable $e) {
                $this->rollBack();

                throw $e;
            }

            return $result;
        }
        // Throw exception if attempts exhausted? Or return null/false?
        // Base implementation might throw LogicException here.
        throw new \LogicException('Transaction attempts exhausted.');
    }

    /**
     * Set a grammar instance with table prefix.
     * Exists for backwards compatibility with Laravel < 12.
     *
     * @param  \Illuminate\Database\Grammar  $grammar
     * @return \Illuminate\Database\Grammar
     */
    public function withTablePrefix($grammar)
    {
        $grammar->setTablePrefix($this->tablePrefix);

        return $grammar;
    }

    /**
     * Quote a string value for safe SQL embedding.
     * Implements PDO::quote() functionality for the API-based connection.
     *
     * @param  string  $value
     * @param  int  $type
     * @return string
     */
    public function quote($value, $type = PDO::PARAM_STR)
    {
        if (is_null($value)) {
            return 'NULL';
        }

        if (is_bool($value)) {
            return $value ? '1' : '0';
        }

        if (is_int($value) || is_float($value)) {
            return (string) $value;
        }

        return SnowflakeStringLiteral::quote((string) $value);
    }
}
