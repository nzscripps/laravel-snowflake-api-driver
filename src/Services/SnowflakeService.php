<?php

declare(strict_types=1);

namespace LaravelSnowflakeApi\Services;

use Exception;
use Generator;
use Illuminate\Support\Collection;
use Illuminate\Support\Facades\Cache;
use Illuminate\Support\Facades\Log;
use LaravelSnowflakeApi\Exceptions\SnowflakeApiException;
use LaravelSnowflakeApi\Exceptions\StatementOutcomeUnknownException;
use LaravelSnowflakeApi\Traits\DebugLogging;
use Symfony\Component\HttpClient\Exception\JsonException;
use Symfony\Component\HttpClient\HttpClient;
use Symfony\Contracts\HttpClient\ResponseInterface;
use Throwable;

class SnowflakeService
{
    use DebugLogging;

    private const CODE_SUCCESS = '090001';

    private const CODE_ASYNC = '333334';

    private const STATEMENT_POLL_INTERVAL_MICROSECONDS = 250000;

    /**
     * Whether diagnostic logging is enabled
     * Set via SNOWFLAKE_DIAGNOSTIC_LOGGING=true
     *
     * @var bool|null
     */
    private $diagnosticLoggingEnabled = null;

    /**
     * Configuration for Snowflake API
     *
     * @var SnowflakeConfig
     */
    private $config;

    /**
     * HTTP Client instance for reuse
     *
     * @var \Symfony\Contracts\HttpClient\HttpClientInterface
     */
    private $httpClient;

    /**
     * Timestamp when HTTP client was created
     *
     * @var int
     */
    private $httpClientCreatedAt = 0;

    /**
     * Maximum age in seconds before recreating HTTP client
     * Recreating the client prevents connection leaks, DNS cache staleness,
     * and HTTP/2 connection age issues in long-running processes (Octane/FrankenPHP)
     *
     * @var int
     */
    private const HTTP_CLIENT_MAX_AGE = 3600; // 1 hour

    /**
     * Snowflake SQL API cloud-service rate limits return HTTP 429 and/or the message
     * "Request rate exceeds max. Try later." — retries should use backoff (Snowflake docs).
     *
     * @see https://docs.snowflake.com/en/developer-guide/sql-api/index
     */
    private const SQL_API_RATE_LIMIT_MAX_ATTEMPTS = 10;

    private const SQL_API_RATE_LIMIT_INITIAL_DELAY_MS = 2000;

    /**
     * The SQL API's largest request `timeout`; it reads 0 as this value, never as "no limit".
     */
    private const MAX_STATEMENT_TIMEOUT_SECONDS = 604800;

    private const MAX_QUERY_TAG_LENGTH = 2000;

    /**
     * How long the client keeps polling past a statement timeout, so that Snowflake's own
     * timeout error (HTTP 408, code 000630) arrives before the client gives up and cancels.
     */
    private const STATEMENT_TIMEOUT_CLIENT_GRACE_SECONDS = 30;

    /**
     * Sent as the request's `timeout`: Snowflake cancels the statement server-side after it.
     * Null leaves the account/user STATEMENT_TIMEOUT_IN_SECONDS in force.
     */
    private ?int $statementTimeoutSeconds = null;

    /**
     * Sent as the request's QUERY_TAG parameter.
     */
    private ?string $queryTag = null;

    /**
     * Thread-safe token provider
     *
     * @var ThreadSafeTokenProvider
     */
    private $tokenProvider;

    /**
     * Initialize the Snowflake API service
     *
     * @param  string  $baseUrl  The base URL for the Snowflake API
     * @param  string  $account  The Snowflake account identifier
     * @param  string  $user  The Snowflake username
     * @param  string  $publicKey  The public key fingerprint
     * @param  string  $privateKey  The private key content (PEM format)
     * @param  string  $privateKeyPassphrase  The passphrase for the private key
     * @param  string  $warehouse  The Snowflake warehouse to use
     * @param  string  $database  The Snowflake database to use
     * @param  string  $schema  The Snowflake schema to use
     * @param  int  $timeout  Timeout in seconds for query execution
     * @param  string|null  $cacheDriver  The Laravel cache store to use for Snowflake tokens
     * @param  int  $partitionConcurrency  Maximum concurrent result partition fetches
     */
    public function __construct(
        string $baseUrl,
        string $account,
        string $user,
        string $publicKey,
        string $privateKey,
        string $privateKeyPassphrase,
        string $warehouse,
        string $database,
        string $schema,
        int $timeout,
        ?string $cacheDriver = null,
        int $partitionConcurrency = 4
    ) {
        $this->config = new SnowflakeConfig(
            $baseUrl,
            $account,
            $user,
            $publicKey,
            $privateKey,
            $privateKeyPassphrase,
            $warehouse,
            $database,
            $schema,
            $timeout,
            $cacheDriver,
            $partitionConcurrency
        );

        // Initialize thread-safe token provider
        $this->tokenProvider = new ThreadSafeTokenProvider($this->config);

        // HTTP client will be created lazily on first use via getHttpClient()
        // This allows periodic recreation in long-running processes
        $this->httpClient = null;
        $this->httpClientCreatedAt = 0;

        $this->debugLog('SnowflakeService: Initialized', [
            'baseUrl' => $this->config->getBaseUrl(),
            'account' => $this->config->getAccount(),
            'user' => $this->config->getUser(),
            'warehouse' => $this->config->getWarehouse(),
            'database' => $this->config->getDatabase(),
            'schema' => $this->config->getSchema(),
            'timeout' => $this->config->getTimeout(),
            'cache_driver' => $this->config->getCacheDriver(),
            'partition_concurrency' => $this->config->getPartitionConcurrency(),
            'has_privateKey' => ! empty($this->config->getPrivateKey()),
            'has_publicKey' => ! empty($this->config->getPublicKey()),
            'has_passphrase' => ! empty($this->config->getPrivateKeyPassphrase()),
        ]);
    }

    /**
     * Get or create HTTP client with automatic recreation for long-running processes
     *
     * This method implements periodic client recreation to address three issues
     * in long-running PHP processes (Laravel Octane, FrankenPHP):
     *
     * 1. **TCP Connection Leaks**: Symfony HttpClient keeps connections ESTABLISHED
     *    indefinitely. Without recreation, a 24-hour worker can accumulate 240+
     *    connections, leading to file descriptor exhaustion.
     *
     * 2. **DNS Cache Staleness**: DNS resolutions are cached for the client lifetime.
     *    If Snowflake's IPs change (load balancing, failover), the cached DNS
     *    causes connection failures.
     *
     * 3. **HTTP/2 Connection Age**: Snowflake may close idle HTTP/2 connections
     *    server-side after 2-3 hours, but cURL keeps trying to reuse them,
     *    causing "connection reset by peer" errors.
     *
     * **Performance Impact**: Recreation overhead is ~1-5ms, amortized over ~3600 requests
     * per hour = 0.0000004% overhead per request (negligible).
     *
     * **Connection Reuse**: Within the 1-hour window, HTTP keep-alive and HTTP/2
     * multiplexing work normally, providing full performance benefits.
     *
     * @return \Symfony\Contracts\HttpClient\HttpClientInterface
     */
    private function getHttpClient()
    {
        $now = time();

        // Recreate client if null or older than max age
        if ($this->httpClient === null || ($now - $this->httpClientCreatedAt) > self::HTTP_CLIENT_MAX_AGE) {
            $clientOptions = [
                'timeout' => $this->config->getTimeout(),
                'http_version' => '2.0',
                'max_redirects' => 5,
                'verify_peer' => true,
                'verify_host' => true,
            ];

            // Add connection lifetime limit if PHP 8.2+ and cURL 7.80+
            // This forces cURL to close and reopen connections older than 30 minutes
            // providing defense-in-depth against connection age issues
            if (defined('CURLOPT_MAXLIFETIME_CONN')) {
                $clientOptions['extra'] = [
                    'curl' => [
                        CURLOPT_MAXLIFETIME_CONN => 1800, // 30 minutes
                    ],
                ];
            }

            $this->httpClient = HttpClient::create($clientOptions);
            $this->httpClientCreatedAt = $now;

            $this->debugLog('SnowflakeService: HTTP client recreated', [
                'timestamp' => date('Y-m-d H:i:s', $now),
                'next_recreation_at' => date('Y-m-d H:i:s', $now + self::HTTP_CLIENT_MAX_AGE),
                'has_maxlifetime_conn' => defined('CURLOPT_MAXLIFETIME_CONN'),
            ]);
        }

        return $this->httpClient;
    }

    /**
     * Reset transient resources held by this service so the next request rebuilds them.
     *
     * Nulls out the cached Symfony HttpClient (closing curl handles, DNS cache, and
     * accumulated TCP connections) and resets the creation timestamp. The next call
     * to {@see getHttpClient()} will lazily build a fresh client. Safe to call from
     * any long-running worker teardown hook (Octane RequestTerminated, queue worker
     * loop, FrankenPHP request boundary).
     */
    public function resetForLongRunningRequest(): void
    {
        $this->httpClient = null;
        $this->httpClientCreatedAt = 0;

        $this->debugLog('SnowflakeService: HTTP client reset for long-running worker');
    }

    /**
     * A copy of this service whose statements carry a statement timeout and/or query tag.
     *
     * Every SQL API request runs in a session of its own, so `ALTER SESSION SET
     * STATEMENT_TIMEOUT_IN_SECONDS`, `ALTER SESSION SET QUERY_TAG` or `USE WAREHOUSE` sent as
     * a separate statement changes nothing for the statements after it. These options are
     * sent on every request the copy makes instead. This service is left unchanged, so the
     * copy can be used beside it, including under {@see ConcurrentStatements::run()}.
     *
     * An option left null keeps the value this service already carries.
     *
     * @param  int|null  $timeoutSeconds  1..604800; Snowflake cancels the statement after it
     *                                    (HTTP 408, code 000630). The client keeps polling up
     *                                    to 30 s past it, or its own configured timeout if later.
     * @param  string|null  $queryTag  1..2000 characters, recorded in QUERY_HISTORY.QUERY_TAG
     *
     * @throws \InvalidArgumentException For a value the SQL API would refuse or read differently
     */
    public function withStatementOptions(?int $timeoutSeconds = null, ?string $queryTag = null): static
    {
        if ($timeoutSeconds !== null && ($timeoutSeconds < 1 || $timeoutSeconds > self::MAX_STATEMENT_TIMEOUT_SECONDS)) {
            throw new \InvalidArgumentException(sprintf(
                'A statement timeout must be between 1 and %d seconds, %d given.',
                self::MAX_STATEMENT_TIMEOUT_SECONDS,
                $timeoutSeconds
            ));
        }

        if ($queryTag !== null && ($queryTag === '' || strlen($queryTag) > self::MAX_QUERY_TAG_LENGTH)) {
            throw new \InvalidArgumentException(sprintf(
                'A query tag must be between 1 and %d characters, %d given.',
                self::MAX_QUERY_TAG_LENGTH,
                strlen($queryTag)
            ));
        }

        $copy = clone $this;
        $copy->statementTimeoutSeconds = $timeoutSeconds ?? $this->statementTimeoutSeconds;
        $copy->queryTag = $queryTag ?? $this->queryTag;

        return $copy;
    }

    /**
     * Test the connection by attempting to generate an access token
     */
    public function testConnection(): void
    {
        $this->debugLog('SnowflakeService: Testing connection');
        try {
            $token = $this->getAccessToken();
            $this->debugLog('SnowflakeService: Connection test successful - token generated');
        } catch (Exception $e) {
            $this->handleError($e, 'Connection test failed');
            throw new SnowflakeApiException('Connection test failed: '.$e->getMessage(), 0, $e);
        }
    }

    /**
     * Execute a SQL query and return the results as a collection
     *
     * @param  string  $query  The SQL query to execute
     * @return Collection The query results
     */
    public function ExecuteQuery(string $query): Collection
    {
        $this->debugLog('SnowflakeService: Starting query execution', [
            'query' => $query,
        ]);

        try {
            $rows = $this->executeQueryMapped($query, static fn (array $row): array => $row);
            $collection = collect($rows);
            $this->debugLog('SnowflakeService: Query execution completed', [
                'total_results' => $collection->count(),
            ]);

            return $collection;
        } catch (Exception $e) {
            $this->handleError($e, 'Error executing query', ['query' => $query]);
            throw $e;
        }
    }

    /**
     * Execute a SQL query and map each converted row directly into the caller's
     * target representation.
     *
     * This avoids a full intermediate associative-row array for callers such as
     * SnowflakeApiConnection::select(), which ultimately need row objects.
     *
     * @return array<int, mixed>
     */
    public function executeQueryMapped(string $query, callable $rowMapper): array
    {
        $result = $this->executeQueryResult($query);
        $rows = $result->mapRows($rowMapper);

        $this->debugLog('SnowflakeService: Processed mapped result data', [
            'row_count' => count($rows),
        ]);

        return $rows;
    }

    /**
     * Execute a SQL query and yield converted associative rows partition by
     * partition. This is the low-memory read path for large result sets.
     *
     * @return Generator<int, array<string, mixed>>
     */
    public function cursor(string $query): Generator
    {
        $this->debugLog('SnowflakeService: Starting cursor query execution', [
            'query' => $query,
        ]);

        try {
            $statementId = $this->postStatement($query);
            $result = $this->waitForStatement($statementId);

            foreach ($result->rows() as $row) {
                yield $row;
            }

            if ($result->getPageTotal() <= 1) {
                return;
            }

            foreach (range(2, $result->getPageTotal()) as $page) {
                $pageData = $this->fetchPartitionWithRetry($statementId, $page);

                foreach ($result->rowsFrom($pageData) as $row) {
                    yield $row;
                }
            }
        } catch (Exception $e) {
            $this->handleError($e, 'Error executing cursor query', ['query' => $query]);
            throw $e;
        }
    }

    /**
     * Execute a single DML statement (INSERT/UPDATE/DELETE/MERGE) and return
     * the rows Snowflake reports it changed.
     *
     * Unlike ExecuteQuery()/executeQueryMapped(), which treat any completed
     * request as a success, this distinguishes three outcomes:
     *  - Snowflake answered and RAN the statement: returns a DmlResult built
     *    from the response's `stats` object or its output row — see
     *    {@see DmlResult::fromResult()}.
     *  - Snowflake answered and REFUSED the statement (an HTTP 4xx: a SQL
     *    error, or the SQL API's 429 rate limiter rejecting the request
     *    before it ever ran): the original exception propagates unchanged,
     *    since nothing executed.
     *  - Anything else — a transport failure while submitting or polling, an
     *    HTTP 5xx, or waitForStatement()'s own timeout-cancel path — means we
     *    cannot tell whether the statement executed. That is reported as
     *    {@see StatementOutcomeUnknownException} rather than guessed at
     *    either way; a cancelled statement racing the statement's own commit
     *    is a known trap, so a cancel is never treated as proof of "nothing
     *    ran".
     *
     * @param  string  $statement  The DML statement to execute
     * @return DmlResult The rows inserted/updated/deleted
     *
     * @throws StatementOutcomeUnknownException If the outcome could not be confirmed
     */
    public function executeDml(string $statement): DmlResult
    {
        $this->debugLog('SnowflakeService: Executing DML statement', [
            'statement' => $statement,
        ]);

        try {
            $statementId = $this->postStatement($statement);
        } catch (Throwable $e) {
            if ($this->refusedBeforeExecution($e)) {
                throw $e;
            }

            throw StatementOutcomeUnknownException::whileSubmitting($e);
        }

        try {
            $result = $this->waitForStatement($statementId);
        } catch (Throwable $e) {
            if ($this->refusedBeforeExecution($e)) {
                throw $e;
            }

            throw StatementOutcomeUnknownException::whileWaiting($statementId, $e);
        }

        if (! $result->isExecuted()) {
            // waitForStatement()'s own timeout elapsed and it cancelled the
            // statement on our behalf. The cancel call can race the
            // statement's own commit, so this is never proof nothing ran.
            throw StatementOutcomeUnknownException::afterCancel($statementId);
        }

        return DmlResult::fromResult($result);
    }

    /**
     * Whether an exception's code is an HTTP 4xx Snowflake API response.
     *
     * A 4xx means Snowflake's SQL API answered the request and refused it
     * before anything executed: {@see toArray()}'s `$statusCode >= 400`
     * branch, and the 429 SQL-API-rate-limit retries in {@see makeRequest()},
     * both set the thrown exception's code to that HTTP status. Any other
     * code — 0 for a transport failure that never reached Snowflake (see
     * {@see toArray()}'s "Response body is empty" JsonException), or a 5xx —
     * means the request's fate is unknown: it may have reached Snowflake and
     * executed before the failure occurred, so it is never safe to assume
     * "nothing ran".
     *
     * 408 is the exception: Snowflake cancelled a statement that had already
     * started, on a statement timeout ({@see withStatementOptions()}) or a
     * warehouse timeout (code 000630). Like the client's own cancel, that can
     * race the statement's commit, so it is an unknown outcome too.
     */
    private function refusedBeforeExecution(Throwable $e): bool
    {
        $code = (int) $e->getCode();

        return $code >= 400 && $code < 500 && $code !== 408;
    }

    private function executeQueryResult(string $query): Result
    {
        $statementId = $this->postStatement($query);
        $this->debugLog('SnowflakeService: Statement posted', ['statementId' => $statementId]);

        // Under ConcurrentStatements::run() the other tasks post their statements
        // before this one is polled for the first time; otherwise a no-op.
        ConcurrentStatements::pause(0);

        $result = $this->waitForStatement($statementId);
        $this->fetchRemainingPartitions($statementId, $result);

        return $result;
    }

    private function waitForStatement(string $statementId): Result
    {
        $result = $this->getResult($statementId);
        $this->debugLog('SnowflakeService: Initial result retrieved', [
            'executed' => $result->isExecuted(),
            'id' => $result->getId(),
        ]);

        $clientTimeout = $this->statementTimeoutSeconds === null
            ? $this->config->getTimeout()
            : max($this->config->getTimeout(), $this->statementTimeoutSeconds + self::STATEMENT_TIMEOUT_CLIENT_GRACE_SECONDS);

        $startTime = time();
        while (! $result->isExecuted()) {
            $timeElapsed = time() - $startTime;

            if ($timeElapsed >= $clientTimeout) {
                $this->cancelStatement($statementId);

                return new Result($this);
            }

            ConcurrentStatements::pause(self::STATEMENT_POLL_INTERVAL_MICROSECONDS);
            $result = $this->getResult($statementId);
        }

        return $result;
    }

    private function fetchRemainingPartitions(string $statementId, Result $result): void
    {
        if ($result->getPageTotal() <= 1) {
            return;
        }

        $this->debugLog('SnowflakeService: Multiple pages detected, retrieving all pages', [
            'total_pages' => $result->getPageTotal(),
            'partition_concurrency' => $this->config->getPartitionConcurrency(),
        ]);

        foreach (array_chunk(range(2, $result->getPageTotal()), $this->config->getPartitionConcurrency()) as $pages) {
            $this->fetchPartitionBatch($statementId, $result, $pages);
        }
    }

    /**
     * @param  array<int, int>  $pages
     */
    private function fetchPartitionBatch(string $statementId, Result $result, array $pages): void
    {
        $responses = [];
        $pageToResponseMap = [];
        foreach ($pages as $page) {
            $url = sprintf(
                'https://%s.snowflakecomputing.com/api/v2/statements/%s?%s',
                $this->config->getAccount(),
                $statementId,
                http_build_query(['partition' => $page - 1])
            );
            $response = $this->getHttpClient()->request('GET', $url, [
                'headers' => $this->getHeaders(),
            ]);
            $responses[$page] = $response;
            $pageToResponseMap[spl_object_id($response)] = $page;
        }

        // Process responses as they complete, with retry for failures
        $failedPages = [];
        foreach ($this->getHttpClient()->stream($responses) as $response => $chunk) {
            if ($chunk->isFirst()) {
                $this->debugLog('SnowflakeService: Started receiving page response');
            } elseif ($chunk->isLast()) {
                $pageNumber = $pageToResponseMap[spl_object_id($response)] ?? 'unknown';
                try {
                    $pageData = $this->toArray($response);
                    $result->addPageData($pageData['data'] ?? []);
                } catch (Exception $e) {
                    $this->logPartitionStreamingFailure($statementId, $result, $response, $chunk, $pageNumber, $e);

                    // Track failed pages for retry
                    $this->debugLog('SnowflakeService: Page fetch failed, will retry', [
                        'page' => $pageNumber,
                        'error' => $e->getMessage(),
                    ]);
                    if (is_int($pageNumber)) {
                        $failedPages[] = $pageNumber;
                    }
                }
            }
        }

        // Retry failed pages with exponential backoff
        if (! empty($failedPages)) {
            $this->debugLog('SnowflakeService: Retrying failed pages', [
                'failed_pages' => $failedPages,
            ]);

            foreach ($failedPages as $page) {
                $retryData = $this->fetchPartitionWithRetry($statementId, $page);
                $result->addPageData($retryData);
            }
        }
    }

    private function logPartitionStreamingFailure(
        string $statementId,
        Result $result,
        ResponseInterface $response,
        object $chunk,
        int|string $pageNumber,
        Exception $e
    ): void {
        if (! $this->isDiagnosticLoggingEnabled()) {
            return;
        }

        $streamingDetails = [
            'context' => 'streaming_partition_failure',
            'statement_id' => $statementId,
            'partition' => $pageNumber,
            'total_partitions' => $result->getPageTotal(),
            'error_message' => $e->getMessage(),
            'error_code' => $e->getCode(),
            'chunk_is_timeout' => method_exists($chunk, 'isTimeout') ? $chunk->isTimeout() : null,
        ];

        // Try to get response info even though it may have failed
        try {
            $info = $response->getInfo();
            $streamingDetails['http_code'] = $info['http_code'] ?? null;
            $streamingDetails['total_time_ms'] = isset($info['total_time']) ? round($info['total_time'] * 1000, 2) : null;
            $streamingDetails['primary_ip'] = $info['primary_ip'] ?? 'unknown';
            $streamingDetails['url'] = $info['url'] ?? 'unknown';
        } catch (Exception $infoError) {
            $streamingDetails['info_error'] = $infoError->getMessage();
        }

        $this->diagnosticLog('Partition fetch failed during streaming', $streamingDetails);
    }

    /**
     * Get a valid Snowflake API access token
     *
     * This method delegates to ThreadSafeTokenProvider which implements:
     * - Atomic token generation (prevents thundering herd)
     * - Double-checked locking (optimizes performance)
     * - Hierarchical caching (static -> Laravel cache -> generate)
     * - Graceful degradation (falls back if locking fails)
     *
     * @return string The JWT access token for Snowflake API
     *
     * @throws SnowflakeApiException If unable to generate the token
     */
    private function getAccessToken(): string
    {
        return $this->tokenProvider->getToken();
    }

    /**
     * Post a SQL statement to Snowflake for execution
     *
     * @param  string  $statement  The SQL statement to execute
     * @return string The statement handle ID
     */
    public function postStatement(string $statement): string
    {
        $this->debugLog('SnowflakeService: Posting statement', [
            'statement' => $statement,
        ]);

        try {
            $url = $this->buildApiUrl('statements', [
                'async' => 'true',
                'nullable' => 'true',
            ]);

            $data = [
                'statement' => $statement,
                'warehouse' => $this->config->getWarehouse(),
                'database' => $this->config->getDatabase(),
                'schema' => $this->config->getSchema(),
                'resultSetMetaData' => [
                    'format' => 'json',
                ],
                'parameters' => [
                    'DATE_OUTPUT_FORMAT' => 'YYYY-MM-DD',
                    'TIME_OUTPUT_FORMAT' => 'HH24:MI:SS.FF',
                    'TIMESTAMP_OUTPUT_FORMAT' => 'YYYY-MM-DD HH24:MI:SS.FF',
                    'TIMESTAMP_NTZ_OUTPUT_FORMAT' => 'YYYY-MM-DD HH24:MI:SS.FF',
                    'TIMESTAMP_LTZ_OUTPUT_FORMAT' => 'YYYY-MM-DD HH24:MI:SS.FF TZH:TZM',
                    'TIMESTAMP_TZ_OUTPUT_FORMAT' => 'YYYY-MM-DD HH24:MI:SS.FF TZH:TZM',
                ],
            ];

            // Per request, because no session outlives one: see withStatementOptions().
            if ($this->statementTimeoutSeconds !== null) {
                $data['timeout'] = $this->statementTimeoutSeconds;
            }

            if ($this->queryTag !== null) {
                $data['parameters']['QUERY_TAG'] = $this->queryTag;
            }

            $content = $this->makeRequest('POST', $url, [
                'json' => $data,
            ]);

            $this->hasResult($content, [self::CODE_ASYNC]);

            $this->debugLog('SnowflakeService: Statement posted successfully', [
                'statementHandle' => $content['statementHandle'],
            ]);

            return $content['statementHandle'];
        } catch (Exception $e) {
            $this->handleError($e, 'Error posting statement', ['statement' => $statement]);
            throw $e;
        }
    }

    /**
     * Get statement results for a specific page
     *
     * @param  string  $id  Statement handle ID
     * @param  int  $page  Page number to retrieve (1-based)
     * @return array The statement results
     */
    public function getStatement(string $id, int $page): array
    {
        $this->debugLog('SnowflakeService: Getting statement results', [
            'statementId' => $id,
            'page' => $page,
        ]);

        try {
            $variables = http_build_query([
                'partition' => $page - 1,
            ]);

            $url = sprintf('https://%s.snowflakecomputing.com/api/v2/statements/%s?%s',
                $this->config->getAccount(),
                $id,
                $variables
            );

            $result = $this->makeRequest('GET', $url);

            $this->debugLog('SnowflakeService: Statement results retrieved', [
                'code' => $result['code'] ?? 'no-code',
                'has_data' => isset($result['data']),
                'data_count' => isset($result['data']) ? count($result['data']) : 0,
            ]);

            return $result;
        } catch (Exception $e) {
            $this->handleError($e, 'Error getting statement', [
                'statementId' => $id,
                'page' => $page,
            ]);
            throw $e;
        }
    }

    /**
     * Fetch a partition with retry logic and exponential backoff
     *
     * This method handles transient failures (HTTP 5xx) when fetching result
     * partitions from Snowflake. Snowflake's API occasionally returns 500 errors
     * on large result sets, particularly for higher partition numbers.
     *
     * Retry strategy:
     * - Up to 3 attempts for generic transient errors (5xx, timeouts, …), or up to 10 for SQL API
     *   rate limiting (HTTP 429 / "request rate exceeds max") per Snowflake guidance
     * - Exponential backoff: 500ms base for generic transient errors; 2000ms base for rate limits
     * - Logs each retry attempt for debugging
     *
     * @param  string  $statementId  Statement handle ID
     * @param  int  $page  Page number to retrieve (1-based)
     * @param  int  $maxRetries  Maximum attempts for non-rate-limit transient errors (default: 3)
     * @return array<int, mixed> Row data for the partition
     */
    private function fetchPartitionWithRetry(string $statementId, int $page, int $maxRetries = 3): array
    {
        $retryStartTime = microtime(true);

        for ($attempt = 1; ; $attempt++) {
            $attemptStartTime = microtime(true);

            try {
                $this->debugLog('SnowflakeService: Fetching partition with retry', [
                    'statementId' => $statementId,
                    'page' => $page,
                    'attempt' => $attempt,
                    'max_retries_transient' => $maxRetries,
                    'max_retries_rate_limited' => self::SQL_API_RATE_LIMIT_MAX_ATTEMPTS,
                ]);

                $result = $this->getStatement($statementId, $page);

                $attemptDuration = round((microtime(true) - $attemptStartTime) * 1000, 2);
                $this->debugLog('SnowflakeService: Partition retry successful', [
                    'page' => $page,
                    'attempt' => $attempt,
                    'data_count' => isset($result['data']) ? count($result['data']) : 0,
                    'attempt_duration_ms' => $attemptDuration,
                ]);

                // Log successful retry for diagnostics
                if ($attempt > 1 && $this->isDiagnosticLoggingEnabled()) {
                    $this->diagnosticLog('Partition retry succeeded', [
                        'context' => 'partition_retry_success',
                        'statement_id' => $statementId,
                        'partition' => $page,
                        'successful_attempt' => $attempt,
                        'total_retry_duration_ms' => round((microtime(true) - $retryStartTime) * 1000, 2),
                    ]);
                }

                return $result['data'] ?? [];

            } catch (Exception $e) {
                $errorMessage = $e->getMessage();
                $errorCode = $e->getCode();
                $isRateLimited = $this->isRetryableSqlApiRateLimitError($errorMessage, $errorCode);
                $maxAttemptsForError = $isRateLimited ? self::SQL_API_RATE_LIMIT_MAX_ATTEMPTS : $maxRetries;
                $isTransientError = $this->isTransientError($errorMessage, $errorCode);
                $attemptDuration = round((microtime(true) - $attemptStartTime) * 1000, 2);

                // Log detailed diagnostic information for every failure
                if ($this->isDiagnosticLoggingEnabled()) {
                    $diagnosticContext = [
                        'context' => 'partition_retry_failure',
                        'statement_id' => $statementId,
                        'partition' => $page,
                        'attempt' => $attempt,
                        'max_retries' => $maxAttemptsForError,
                        'error_message' => $errorMessage,
                        'error_code' => $errorCode,
                        'is_transient' => $isTransientError,
                        'attempt_duration_ms' => $attemptDuration,
                        'total_elapsed_ms' => round((microtime(true) - $retryStartTime) * 1000, 2),
                    ];

                    // Extract HTTP status from error message if present
                    if (preg_match('/HTTP\/\d(?:\.\d)?\s+(\d{3})/', $errorMessage, $matches)) {
                        $diagnosticContext['extracted_http_status'] = (int) $matches[1];
                    }

                    // Extract URL from error message if present
                    if (preg_match('/returned for "([^"]+)"/', $errorMessage, $matches)) {
                        $diagnosticContext['failed_url'] = $matches[1];
                    }

                    $this->diagnosticLog('Partition fetch attempt failed', $diagnosticContext);
                }

                $this->debugLog('SnowflakeService: Partition fetch failed', [
                    'page' => $page,
                    'attempt' => $attempt,
                    'error' => $errorMessage,
                    'is_transient' => $isTransientError,
                    'attempt_duration_ms' => $attemptDuration,
                ]);

                // Don't retry if it's not a transient error
                if (! $isTransientError) {
                    Log::error('SnowflakeService: Non-transient error fetching partition, not retrying', [
                        'page' => $page,
                        'error' => $errorMessage,
                        'error_code' => $errorCode,
                    ]);

                    throw $e;
                }

                // If this was the last attempt, log and throw
                if ($attempt >= $maxAttemptsForError) {
                    if ($this->isDiagnosticLoggingEnabled()) {
                        $this->diagnosticLog('All partition retry attempts exhausted', [
                            'context' => 'partition_retry_exhausted',
                            'statement_id' => $statementId,
                            'partition' => $page,
                            'total_attempts' => $maxAttemptsForError,
                            'total_duration_ms' => round((microtime(true) - $retryStartTime) * 1000, 2),
                            'final_error' => $errorMessage,
                        ]);
                    }

                    Log::error('SnowflakeService: All retry attempts failed for partition', [
                        'page' => $page,
                        'attempts' => $maxAttemptsForError,
                        'last_error' => $errorMessage,
                    ]);

                    // Re-throw on final failure so the error propagates
                    throw $e;
                }

                $delayMs = $this->sqlApiRetryDelayMs($attempt, $isRateLimited);
                $this->debugLog('SnowflakeService: Waiting before retry', [
                    'delay_ms' => $delayMs,
                    'next_attempt' => $attempt + 1,
                    'rate_limited' => $isRateLimited,
                ]);

                usleep($delayMs * 1000);
            }
        }

        throw new SnowflakeApiException('Partition fetch retry loop exited without result or exception');
    }

    /**
     * Whether the error indicates Snowflake SQL API cloud-service throttling (safe to retry with backoff).
     */
    private function isRetryableSqlApiRateLimitError(string $message, int $code): bool
    {
        if ($code === 429) {
            return true;
        }

        return str_contains(strtolower($message), 'request rate exceeds max');
    }

    /**
     * Exponential backoff: SQL API rate limits use 2s initial delay per Snowflake guidance; other transient errors use 500ms.
     *
     * @param  int  $attempt  1-based attempt index (same as partition retry loop)
     */
    private function sqlApiRetryDelayMs(int $attempt, bool $rateLimited): int
    {
        $baseMs = $rateLimited ? self::SQL_API_RATE_LIMIT_INITIAL_DELAY_MS : 500;

        return (int) ($baseMs * (2 ** ($attempt - 1)));
    }

    /**
     * Determine if an error is transient and should be retried
     *
     * Transient errors include:
     * - HTTP 5xx errors (server-side failures)
     * - HTTP 429 / SQL API "request rate exceeds max" throttling
     * - Connection reset/timeout errors
     * - Specific Snowflake maintenance errors
     *
     * @param  string  $errorMessage  The error message
     * @param  int  $errorCode  The error code
     * @return bool True if the error is transient
     */
    private function isTransientError(string $errorMessage, int $errorCode = 0): bool
    {
        if ($this->isRetryableSqlApiRateLimitError($errorMessage, $errorCode)) {
            return true;
        }

        // HTTP 5xx errors are transient
        if ($errorCode >= 500 && $errorCode < 600) {
            return true;
        }

        // Check error message for patterns indicating transient failures
        $transientPatterns = [
            'HTTP/2 5',           // HTTP/2 500, 502, 503, etc.
            'HTTP/1.1 5',         // HTTP/1.1 5xx errors
            '500 ',               // HTTP 500 in various formats
            '502 ',               // Bad Gateway
            '503 ',               // Service Unavailable
            '504 ',               // Gateway Timeout
            'connection reset',   // Connection issues
            'timed out',          // Timeout
            'temporarily unavailable',
            'service unavailable',
            'internal server error',
        ];

        $lowerMessage = strtolower($errorMessage);
        foreach ($transientPatterns as $pattern) {
            if (str_contains($lowerMessage, strtolower($pattern))) {
                return true;
            }
        }

        return false;
    }

    /**
     * Cancel a running statement
     *
     * @param  string  $id  Statement handle ID to cancel
     */
    public function cancelStatement(string $id): void
    {
        $this->debugLog('SnowflakeService: Cancelling statement', [
            'statementId' => $id,
        ]);

        try {
            $url = sprintf('https://%s.snowflakecomputing.com/api/v2/statements/%s/cancel',
                $this->config->getAccount(),
                $id
            );

            // Snowflake's /api/v2/statements/{id}/cancel endpoint rejects
            // POSTs that lack Content-Type: application/json or a body with
            // HTTP 415 Unsupported Media Type. Send an explicit empty JSON
            // body so the endpoint accepts the request shape.
            $response = $this->getHttpClient()->request('POST', $url, [
                'headers' => array_merge($this->getHeaders(), [
                    'Content-Type: application/json',
                ]),
                'body' => '{}',
            ]);

            $statusCode = $response->getStatusCode();

            if ($statusCode >= 200 && $statusCode < 300) {
                $this->debugLog('SnowflakeService: Cancellation successful based on status code', [
                    'statusCode' => $statusCode,
                ]);

                // Try to get content, but don't fail if it's empty
                try {
                    $content = $response->getContent(false);

                    if (! empty($content)) {
                        $responseData = json_decode($content, true);

                        if (is_array($responseData) && isset($responseData['code'])) {
                            $this->hasResult($responseData, [self::CODE_SUCCESS]);
                        }
                    }
                } catch (Exception $contentException) {
                    // Log but don't throw - if status code was 2xx, we consider it a success
                    Log::warning('SnowflakeService: Could not process response body, but status code indicates success', [
                        'error' => $contentException->getMessage(),
                    ]);
                }
            } else {
                throw new Exception("Failed to cancel statement, received status code: {$statusCode}");
            }

            $this->debugLog('SnowflakeService: Statement cancelled successfully');
        } catch (Exception $e) {
            $this->handleError($e, 'Error cancelling statement', ['statementId' => $id]);
            throw $e;
        }
    }

    /**
     * Get the result for a statement
     *
     * @param  string  $id  Statement handle ID
     * @return Result The statement result
     */
    public function getResult(string $id): Result
    {
        $this->debugLog('SnowflakeService: Getting result for statement', [
            'statementId' => $id,
        ]);

        try {
            $data = $this->getStatement($id, 1);

            return $this->processResultData($data);
        } catch (Exception $e) {
            $this->handleError($e, 'Error getting result', ['statementId' => $id]);
            throw $e;
        }
    }

    /**
     * Process and validate result data into a Result object
     *
     * @param  array  $data  The data to process
     * @return Result The processed result
     */
    private function processResultData(array $data): Result
    {
        $executed = $data['code'] === self::CODE_SUCCESS;

        $result = new Result($this);
        $result->setId($data['statementHandle']);
        $result->setExecuted($executed);

        if ($executed === false) {
            return $result;
        }

        $this->validateResultStructure($data);

        $result->setTotal($data['resultSetMetaData']['numRows']);
        $result->setPage(1);
        $result->setPageTotal(count($data['resultSetMetaData']['partitionInfo']));
        $result->setFields($data['resultSetMetaData']['rowType']);
        $result->setData($data['data']);
        $result->setTimestamp($data['createdOn']);
        $result->setStats($data['stats'] ?? null);

        return $result;
    }

    /**
     * Validate the structure of result data
     *
     * @param  array  $data  The data to validate
     *
     * @throws Exception If validation fails
     */
    private function validateResultStructure(array $data): void
    {
        // Check for all required fields at once
        $requiredTopLevelFields = ['resultSetMetaData', 'data', 'createdOn'];
        $missingTopLevelFields = array_diff($requiredTopLevelFields, array_keys($data));

        if (! empty($missingTopLevelFields)) {
            $errorMsg = sprintf('Objects "%s" not found', implode(', ', $missingTopLevelFields));
            Log::error('SnowflakeService: Required fields missing in response', [
                'missing_fields' => $missingTopLevelFields,
                'keys_present' => array_keys($data),
            ]);
            throw new Exception($errorMsg);
        }

        // Only proceed if metadata exists
        $requiredMetaFields = ['numRows', 'partitionInfo', 'rowType'];
        $missingMetaFields = array_diff($requiredMetaFields, array_keys($data['resultSetMetaData']));

        if (! empty($missingMetaFields)) {
            $errorMsg = sprintf('Objects "%s" in "resultSetMetaData" not found', implode(', ', $missingMetaFields));
            Log::error('SnowflakeService: Required metadata fields missing in response', [
                'missing_fields' => $missingMetaFields,
                'keys_present' => array_keys($data['resultSetMetaData']),
            ]);
            throw new Exception($errorMsg);
        }
    }

    /**
     * Validate that a result has expected codes
     *
     * @param  array  $data  The data to validate
     * @param  array  $codes  Expected valid codes
     *
     * @throws Exception If validation fails
     */
    private function hasResult(array $data, array $codes): void
    {
        $this->debugLog('SnowflakeService: Validating result data', [
            'expected_codes' => $codes,
            'actual_code' => $data['code'] ?? 'not-set',
        ]);

        try {
            foreach (['code', 'message'] as $field) {
                if (array_key_exists($field, $data) === false) {
                    Log::error('SnowflakeService: Required field missing in response', [
                        'field' => $field,
                        'keys_present' => array_keys($data),
                    ]);
                    throw new Exception('Unacceptable result', 406);
                }
            }

            if (in_array($data['code'], $codes) === false) {
                Log::error('SnowflakeService: Unexpected result code', [
                    'expected_codes' => $codes,
                    'actual_code' => $data['code'],
                    'message' => $data['message'],
                ]);
                throw new Exception(sprintf('%s (%s)', $data['message'], $data['code']), 422);
            }

            foreach (['statementHandle', 'statementStatusUrl'] as $field) {
                if (array_key_exists($field, $data) === false) {
                    Log::error('SnowflakeService: Required field missing in response', [
                        'field' => $field,
                        'keys_present' => array_keys($data),
                    ]);
                    throw new Exception('Unprocessable result', 422);
                }
            }
        } catch (Exception $e) {
            $this->handleError($e, 'Result validation failed');
            throw $e;
        }
    }

    /**
     * Get headers for API requests
     *
     * Token retrieval is handled by ThreadSafeTokenProvider which
     * implements its own caching strategy
     *
     * @return array HTTP headers for Snowflake API requests
     */
    private function getHeaders(): array
    {
        $accessToken = $this->getAccessToken();

        return [
            sprintf('Authorization: Bearer %s', $accessToken),
            'Accept-Encoding: gzip',
            'User-Agent: SnowflakeService/0.5',
            'X-Snowflake-Authorization-Token-Type: KEYPAIR_JWT',
        ];
    }

    /**
     * Make a request to the Snowflake API
     *
     * @param  string  $method  HTTP method (GET, POST, etc.)
     * @param  string  $url  URL to request
     * @param  array  $options  Request options
     * @return array Response as array
     */
    private function makeRequest(string $method, string $url, array $options = []): array
    {
        $this->debugLog('SnowflakeService: Making request', [
            'method' => $method,
            'url' => $url,
        ]);

        $options['headers'] = $this->getHeaders();

        for ($attempt = 1; $attempt <= self::SQL_API_RATE_LIMIT_MAX_ATTEMPTS; $attempt++) {
            try {
                $response = $this->getHttpClient()->request($method, $url, $options);

                return $this->toArray($response);
            } catch (Exception $e) {
                $rateLimited = $this->isRetryableSqlApiRateLimitError($e->getMessage(), $e->getCode());

                if (! $rateLimited || $attempt >= self::SQL_API_RATE_LIMIT_MAX_ATTEMPTS) {
                    $this->handleError($e, 'Error making request', [
                        'method' => $method,
                        'url' => $url,
                    ]);
                    throw $e;
                }

                $delayMs = $this->sqlApiRetryDelayMs($attempt, true);
                $this->debugLog('SnowflakeService: SQL API rate limit on request, retrying after backoff', [
                    'attempt' => $attempt,
                    'max_attempts' => self::SQL_API_RATE_LIMIT_MAX_ATTEMPTS,
                    'delay_ms' => $delayMs,
                    'method' => $method,
                    'url' => $url,
                ]);

                usleep($delayMs * 1000);
                $options['headers'] = $this->getHeaders();
            }
        }

        // Unreachable — loop always returns or throws
        throw new SnowflakeApiException('SQL API request failed after rate-limit retries');
    }

    /**
     * Convert a ResponseInterface to an array
     *
     * @param  ResponseInterface  $response  The response to convert
     * @return array The response as array
     */
    private function toArray(ResponseInterface $response): array
    {
        // Capture raw response info BEFORE any processing
        $rawContent = null;
        $statusCode = null;
        $headers = [];

        try {
            $statusCode = $response->getStatusCode();
            $headers = $response->getHeaders(false);
            $rawContent = $response->getContent(false);
        } catch (Exception $captureError) {
            Log::error('SnowflakeService: Failed to capture raw response', [
                'error' => $captureError->getMessage(),
            ]);
        }

        try {
            if (empty($rawContent)) {
                throw new JsonException('Response body is empty.');
            }

            $content = $rawContent;

            // Handle gzip content
            if ('gzip' === ($headers['content-encoding'][0] ?? null)) {
                $content = $this->gzdecode($content);
            }

            // Remove problematic control characters while preserving valid JSON whitespace
            $content = $this->removeControlChars($content);

            // Decode with optimized options
            $data = json_decode($content, true, 512, JSON_BIGINT_AS_STRING | JSON_THROW_ON_ERROR);

            if ($statusCode >= 400) {
                // Log the raw response for any HTTP error
                Log::error('SnowflakeService: HTTP error response', [
                    'status_code' => $statusCode,
                    'snowflake_code' => $data['code'] ?? 'unknown',
                    'snowflake_message' => $data['message'] ?? 'Unknown error',
                    'response_body' => substr($content, 0, 2000),
                ]);

                throw new Exception(sprintf(
                    'Snowflake error, %s returned with message: %s',
                    $statusCode,
                    $data['message'] ?? 'Unknown error'
                ), $statusCode);
            }

            return $data;
        } catch (Exception $e) {
            // Always log raw response on ANY error
            Log::error('SnowflakeService: Response parsing failed - RAW RESPONSE', [
                'error' => $e->getMessage(),
                'error_code' => $e->getCode(),
                'http_status' => $statusCode,
                'content_type' => $headers['content-type'][0] ?? 'unknown',
                'content_encoding' => $headers['content-encoding'][0] ?? 'none',
                'raw_body_length' => $rawContent ? strlen($rawContent) : 0,
                'raw_body_preview' => $rawContent ? substr($rawContent, 0, 2000) : null,
                'looks_like_html' => $rawContent ? (preg_match('/<(!DOCTYPE|html)/i', $rawContent) === 1) : false,
            ]);

            $this->handleError($e, 'Error converting response to array');
            throw $e;
        }
    }

    /**
     * Remove problematic control characters from a string
     *
     * Removes control characters that are not valid in JSON:
     * - 0x00-0x08: NULL through BACKSPACE
     * - 0x0B: Vertical Tab
     * - 0x0C: Form Feed
     * - 0x0E-0x1F: Shift Out through Unit Separator
     * - 0x7F: DEL
     *
     * Preserves valid JSON whitespace:
     * - 0x09: Tab (\t)
     * - 0x0A: Line Feed (\n)
     * - 0x0D: Carriage Return (\r)
     *
     * @param  string  $content  The content to clean
     * @return string The cleaned content
     */
    private function removeControlChars(string $content): string
    {
        // Pattern matches control chars EXCEPT tab (0x09), LF (0x0A), CR (0x0D)
        // 0x00-0x08, 0x0B-0x0C, 0x0E-0x1F, 0x7F
        $pattern = '/[\x00-\x08\x0B\x0C\x0E-\x1F\x7F]/';

        $result = preg_replace($pattern, '', $content);

        // preg_replace returns null on error (e.g., PCRE backtrack limit exceeded)
        if ($result === null) {
            $this->debugLog('SnowflakeService: preg_replace failed, attempting fallback', [
                'content_length' => strlen($content),
                'preg_last_error' => preg_last_error(),
            ]);

            // Fallback: use str_replace for the most common problematic characters
            $controlChars = [];
            for ($i = 0; $i <= 8; $i++) {
                $controlChars[] = chr($i);
            }
            $controlChars[] = chr(0x0B); // Vertical tab
            $controlChars[] = chr(0x0C); // Form feed
            for ($i = 0x0E; $i <= 0x1F; $i++) {
                $controlChars[] = chr($i);
            }
            $controlChars[] = chr(0x7F); // DEL

            $result = str_replace($controlChars, '', $content);
        }

        return $result;
    }

    /**
     * Decompress gzipped content
     *
     * @param  string  $data  The compressed data (binary)
     * @return string The decompressed content
     */
    private function gzdecode(string $data): string
    {
        // First try native function which is most efficient
        $result = @gzdecode($data);
        if ($result !== false) {
            return $result;
        }

        // Fallback: use inflate_add with ZLIB_FINISH to decompress in one call
        // This is simpler and avoids the complexity of chunked processing
        $inflate = inflate_init(ZLIB_ENCODING_GZIP);
        if ($inflate === false) {
            throw new Exception('Failed to initialize inflate context');
        }

        $content = inflate_add($inflate, $data, ZLIB_FINISH);
        if ($content === false) {
            throw new Exception('Failed to decompress gzip data using inflate fallback');
        }

        return $content;
    }

    /**
     * Handle and log errors consistently
     *
     * @param  Exception  $e  The exception to handle
     * @param  string  $context  Context information
     * @param  array  $additionalData  Additional data to log
     */
    private function handleError(Exception $e, string $context, array $additionalData = []): void
    {
        $errorData = array_merge([
            'error' => $e->getMessage(),
            'trace' => $e->getTraceAsString(),
            'context' => $context,
        ], $additionalData);

        Log::error('SnowflakeService: '.$context, $errorData);
    }

    /**
     * Generate a Snowflake API endpoint URL
     */
    private function buildApiUrl(string $endpoint, array $params = []): string
    {
        $baseUrl = sprintf('https://%s.snowflakecomputing.com/api/v2', $this->config->getAccount());
        $fullUrl = $baseUrl.'/'.ltrim($endpoint, '/');

        if (! empty($params)) {
            $fullUrl .= '?'.http_build_query($params);
        }

        return $fullUrl;
    }

    /**
     * Check if diagnostic logging is enabled
     *
     * Diagnostic logging provides detailed response inspection for debugging
     * API issues. It is separate from debug logging and only enabled when
     * SNOWFLAKE_DIAGNOSTIC_LOGGING=true is set.
     */
    private function isDiagnosticLoggingEnabled(): bool
    {
        if ($this->diagnosticLoggingEnabled === null) {
            $this->diagnosticLoggingEnabled = filter_var(
                env('SNOWFLAKE_DIAGNOSTIC_LOGGING', false),
                FILTER_VALIDATE_BOOLEAN
            );
        }

        return $this->diagnosticLoggingEnabled;
    }

    /**
     * Log diagnostic information for troubleshooting
     *
     * This method logs detailed diagnostic information only when
     * SNOWFLAKE_DIAGNOSTIC_LOGGING=true. It automatically:
     * - Truncates large content fields to prevent log explosion
     * - Redacts sensitive data (tokens, keys)
     * - Uses a dedicated log channel if configured
     *
     * @param  string  $message  Log message
     * @param  array  $context  Additional context data
     */
    private function diagnosticLog(string $message, array $context = []): void
    {
        if (! $this->isDiagnosticLoggingEnabled()) {
            return;
        }

        // Truncate large fields
        $maxBodyLength = (int) env('SNOWFLAKE_DIAGNOSTIC_BODY_LIMIT', 2000);
        $safeContext = $this->truncateLargeFields($context, $maxBodyLength);

        // Redact sensitive data
        $safeContext = $this->redactSensitiveData($safeContext);

        // Use configured log channel or default
        $channel = env('SNOWFLAKE_DIAGNOSTIC_LOG_CHANNEL', null);

        if ($channel) {
            Log::channel($channel)->warning('SnowflakeService DIAGNOSTIC: '.$message, $safeContext);
        } else {
            Log::warning('SnowflakeService DIAGNOSTIC: '.$message, $safeContext);
        }
    }

    /**
     * Truncate large string fields in an array
     *
     * @param  array  $data  Data array to process
     * @param  int  $maxLength  Maximum length for string fields
     * @return array Processed array with truncated strings
     */
    private function truncateLargeFields(array $data, int $maxLength): array
    {
        $fieldsToTruncate = ['raw_body', 'raw_preview', 'content_preview', 'body', 'content'];

        foreach ($fieldsToTruncate as $field) {
            if (isset($data[$field]) && is_string($data[$field]) && strlen($data[$field]) > $maxLength) {
                $data[$field] = substr($data[$field], 0, $maxLength).'... [TRUNCATED, total length: '.strlen($data[$field]).']';
            }
        }

        return $data;
    }

    /**
     * Redact sensitive data from log context
     *
     * @param  array  $data  Data to redact
     * @return array Redacted data
     */
    private function redactSensitiveData(array $data): array
    {
        $sensitiveKeys = ['authorization', 'token', 'password', 'private_key', 'secret'];

        foreach ($data as $key => $value) {
            $lowerKey = strtolower($key);
            foreach ($sensitiveKeys as $sensitiveKey) {
                if (str_contains($lowerKey, $sensitiveKey)) {
                    $data[$key] = '[REDACTED]';
                    break;
                }
            }

            // Recursively process nested arrays
            if (is_array($value)) {
                $data[$key] = $this->redactSensitiveData($value);
            }
        }

        return $data;
    }

    /**
     * Capture detailed response information for diagnostics
     *
     * This method extracts all available information from an HTTP response
     * for debugging purposes. It safely handles responses that may be in
     * error states.
     *
     * @param  ResponseInterface  $response  The response to capture
     * @param  bool  $captureBody  Whether to capture the raw body
     * @return array Captured response details
     */
    private function captureResponseDetails(ResponseInterface $response, bool $captureBody = true): array
    {
        $details = [
            'timestamp' => date('Y-m-d H:i:s.u'),
        ];

        try {
            // Get response info (timing, URL, etc.) - always available
            $info = $response->getInfo();
            $details['url'] = $info['url'] ?? 'unknown';
            $details['http_code'] = $info['http_code'] ?? null;
            $details['total_time_ms'] = isset($info['total_time']) ? round($info['total_time'] * 1000, 2) : null;
            $details['connect_time_ms'] = isset($info['connect_time']) ? round($info['connect_time'] * 1000, 2) : null;
            $details['namelookup_time_ms'] = isset($info['namelookup_time']) ? round($info['namelookup_time'] * 1000, 2) : null;
            $details['redirect_count'] = $info['redirect_count'] ?? 0;
            $details['primary_ip'] = $info['primary_ip'] ?? 'unknown';
        } catch (Exception $e) {
            $details['info_error'] = $e->getMessage();
        }

        try {
            // Get status code
            $details['status_code'] = $response->getStatusCode();
        } catch (Exception $e) {
            $details['status_code_error'] = $e->getMessage();
        }

        try {
            // Get headers (false = don't throw on error)
            $headers = $response->getHeaders(false);
            $details['content_type'] = $headers['content-type'][0] ?? 'unknown';
            $details['content_encoding'] = $headers['content-encoding'][0] ?? 'none';
            $details['content_length'] = $headers['content-length'][0] ?? 'unknown';
            $details['x_snowflake_request_id'] = $headers['x-snowflake-request-id'][0] ?? 'unknown';

            // Capture all headers for full debugging
            $details['response_headers'] = $headers;
        } catch (Exception $e) {
            $details['headers_error'] = $e->getMessage();
        }

        if ($captureBody) {
            try {
                // Get raw body (false = don't throw on HTTP error status)
                $rawBody = $response->getContent(false);
                $details['raw_body_length'] = strlen($rawBody);
                $details['raw_preview'] = substr($rawBody, 0, 2000);

                // Detect response type
                $details['looks_like_html'] = preg_match('/<(!DOCTYPE|html)/i', $rawBody) === 1;
                $details['looks_like_json'] = isset($rawBody[0]) && ($rawBody[0] === '{' || $rawBody[0] === '[');
                $details['looks_like_gzip'] = isset($rawBody[0], $rawBody[1]) && $rawBody[0] === "\x1f" && $rawBody[1] === "\x8b";

                // If it looks like HTML, capture the title/error message
                if ($details['looks_like_html']) {
                    if (preg_match('/<title>([^<]+)<\/title>/i', $rawBody, $matches)) {
                        $details['html_title'] = $matches[1];
                    }
                    if (preg_match('/<h1[^>]*>([^<]+)<\/h1>/i', $rawBody, $matches)) {
                        $details['html_h1'] = $matches[1];
                    }
                }
            } catch (Exception $e) {
                $details['body_error'] = $e->getMessage();
            }
        }

        return $details;
    }
}
