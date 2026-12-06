<?php

declare(strict_types=1);

namespace Tests\Unit\Services;

use Illuminate\Support\Facades\Cache;
use InvalidArgumentException;
use LaravelSnowflakeApi\Exceptions\StatementOutcomeUnknownException;
use LaravelSnowflakeApi\Flavours\Snowflake\Grammars\QueryGrammar;
use LaravelSnowflakeApi\Services\SnowflakeService;
use LaravelSnowflakeApi\Services\ThreadSafeTokenProvider;
use LaravelSnowflakeApi\SnowflakeApiConnection;
use Mockery;
use ReflectionClass;
use Symfony\Component\HttpClient\MockHttpClient;
use Symfony\Component\HttpClient\Response\MockResponse;
use Tests\TestCase;

/**
 * Every SQL API request runs in a session of its own, so ALTER SESSION and USE
 * sent as separate statements never reach the statements that follow them.
 * withStatementOptions() carries a statement timeout and query tag on every
 * request instead.
 */
class SnowflakeServiceStatementOptionsTest extends TestCase
{
    private const STATEMENT_ID = '01c8e349-0b18-feaa-0000-066163049ba2';

    /** @var array<int, array<string, mixed>> */
    private array $postedBodies = [];

    private bool $cancelRequested = false;

    protected function setUp(): void
    {
        parent::setUp();

        Cache::shouldReceive('get')->andReturn(null)->byDefault();
        Cache::shouldReceive('put')->andReturn(true)->byDefault();
        Cache::shouldReceive('lock')->andReturnSelf()->byDefault();
        Cache::shouldReceive('block')->andReturn(null)->byDefault();
    }

    protected function tearDown(): void
    {
        Mockery::close();
        parent::tearDown();
    }

    public function test_a_statement_carries_its_timeout_and_query_tag_on_the_request(): void
    {
        $service = $this->service([$this->executed()])
            ->withStatementOptions(timeoutSeconds: 60, queryTag: 'vp_probe');

        $service->ExecuteQuery('select 1');

        $body = $this->postedBodies[0];
        $this->assertSame(60, $body['timeout']);
        $this->assertSame('vp_probe', $body['parameters']['QUERY_TAG']);
        $this->assertSame('YYYY-MM-DD', $body['parameters']['DATE_OUTPUT_FORMAT'], 'output formats are kept');
        $this->assertArrayNotHasKey('STATEMENT_TIMEOUT_IN_SECONDS', $body['parameters'], 'the SQL API refuses it with 400');
    }

    public function test_a_statement_without_options_sends_no_timeout_or_query_tag(): void
    {
        $this->service([$this->executed()])->ExecuteQuery('select 1');

        $this->assertArrayNotHasKey('timeout', $this->postedBodies[0]);
        $this->assertArrayNotHasKey('QUERY_TAG', $this->postedBodies[0]['parameters']);
    }

    public function test_the_options_apply_to_the_returned_copy_only(): void
    {
        $service = $this->service([$this->executed(), $this->executed()]);
        $scoped = $service->withStatementOptions(timeoutSeconds: 60);

        $scoped->ExecuteQuery('select 1');
        $service->ExecuteQuery('select 2');

        $this->assertNotSame($service, $scoped);
        $this->assertSame(60, $this->postedBodies[0]['timeout']);
        $this->assertArrayNotHasKey('timeout', $this->postedBodies[1]);
    }

    public function test_options_given_later_replace_only_the_ones_they_name(): void
    {
        $service = $this->service([$this->executed()])
            ->withStatementOptions(timeoutSeconds: 60, queryTag: 'first')
            ->withStatementOptions(queryTag: 'second');

        $service->ExecuteQuery('select 1');

        $this->assertSame(60, $this->postedBodies[0]['timeout']);
        $this->assertSame('second', $this->postedBodies[0]['parameters']['QUERY_TAG']);
    }

    /**
     * @dataProvider invalidOptions
     */
    public function test_an_option_the_sql_api_would_not_honour_is_refused(?int $timeout, ?string $tag): void
    {
        $this->expectException(InvalidArgumentException::class);

        $this->service([])->withStatementOptions(timeoutSeconds: $timeout, queryTag: $tag);
    }

    /**
     * @return array<string, array{0: ?int, 1: ?string}>
     */
    public static function invalidOptions(): array
    {
        return [
            // 0 means "the 7-day maximum" to the SQL API, never "no limit".
            'zero timeout' => [0, null],
            'negative timeout' => [-1, null],
            'timeout above the SQL API maximum' => [604801, null],
            'empty query tag' => [null, ''],
            'query tag above 2000 characters' => [null, str_repeat('x', 2001)],
        ];
    }

    public function test_the_client_waits_past_its_own_timeout_while_the_statement_timeout_is_longer(): void
    {
        // Client timeout 0 cancels on the first poll unless the statement
        // timeout lets Snowflake's own, exact error arrive first.
        $service = $this->service([$this->running(), $this->executed()], 0)
            ->withStatementOptions(timeoutSeconds: 1);

        $rows = $service->ExecuteQuery('select 1');

        $this->assertFalse($this->cancelRequested);
        $this->assertCount(1, $rows);
    }

    public function test_a_server_side_timeout_on_dml_is_an_unknown_outcome(): void
    {
        // What the SQL API answered on SFDVDH on 2026-12-06 for
        // CALL SYSTEM$WAIT(30) posted with timeout 5.
        $timedOut = new MockResponse(json_encode([
            'code' => '000630',
            'message' => 'Statement reached its statement or warehouse timeout of 5 second(s) and was canceled.',
            'sqlState' => '57014',
            'statementHandle' => null,
        ]), ['http_code' => 408]);

        $service = $this->service([$timedOut])->withStatementOptions(timeoutSeconds: 5);

        try {
            $service->executeDml('UPDATE t SET x = 1 WHERE id = 42');
            $this->fail('Expected a StatementOutcomeUnknownException.');
        } catch (StatementOutcomeUnknownException $e) {
            $this->assertSame(self::STATEMENT_ID, $e->getStatementHandle());
        }
    }

    public function test_a_connection_with_options_posts_through_its_own_copy(): void
    {
        $connection = (new ReflectionClass(SnowflakeApiConnection::class))->newInstanceWithoutConstructor();
        $connection->setQueryGrammar(new QueryGrammar($connection));
        // Connection::run() refuses a null PDO; the SQL API never uses it.
        $connection->setPdo('snowflake-api');
        $this->setPrivateProperty($connection, 'snowflakeService', $this->service([$this->executed(), $this->executed()]));

        $scoped = $connection->withStatementOptions(timeoutSeconds: 120, queryTag: 'vp_wot');

        $scoped->select('select 1');
        $connection->select('select 2');

        $this->assertNotSame($connection, $scoped);
        $this->assertSame($scoped, $scoped->query()->getConnection());
        $this->assertSame(120, $this->postedBodies[0]['timeout']);
        $this->assertSame('vp_wot', $this->postedBodies[0]['parameters']['QUERY_TAG']);
        $this->assertArrayNotHasKey('timeout', $this->postedBodies[1]);
    }

    public function test_a_connection_with_options_keeps_the_grammar_settings_of_its_original(): void
    {
        $connection = (new ReflectionClass(SnowflakeApiConnection::class))->newInstanceWithoutConstructor();
        $grammar = new QueryGrammar($connection);
        $grammar->setQuoteIdentifiers(true);
        $connection->setQueryGrammar($grammar);
        $this->setPrivateProperty($connection, 'snowflakeService', $this->service([]));

        $scoped = $connection->withStatementOptions(timeoutSeconds: 60);

        $this->assertSame($grammar, $scoped->getQueryGrammar());
        $this->assertSame(
            $connection->query()->from('orders')->select('id')->toSql(),
            $scoped->query()->from('orders')->select('id')->toSql(),
        );
    }

    /**
     * @param  array<int, MockResponse>  $pollResponses  answered in order to each GET
     */
    private function service(array $pollResponses, int $timeout = 30): SnowflakeService
    {
        $client = new MockHttpClient(function (string $method, string $url, array $options) use (&$pollResponses) {
            if (str_contains($url, '/cancel')) {
                $this->cancelRequested = true;

                return new MockResponse('{}', ['http_code' => 200]);
            }

            if ($method === 'POST') {
                $this->postedBodies[] = json_decode($options['body'], true);

                return new MockResponse(json_encode([
                    'statementHandle' => self::STATEMENT_ID,
                    'code' => '333334',
                    'message' => 'Asynchronous execution in progress.',
                    'statementStatusUrl' => '/api/v2/statements/'.self::STATEMENT_ID,
                ]), ['http_code' => 202]);
            }

            return array_shift($pollResponses) ?? $this->running();
        });

        $service = new SnowflakeService(
            'https://test.snowflakecomputing.com',
            'test_account',
            'test_user',
            'test_public_key_fingerprint',
            'unused-private-key',
            '',
            'test_warehouse',
            'test_database',
            'test_schema',
            $timeout
        );

        $tokenProvider = Mockery::mock(ThreadSafeTokenProvider::class);
        $tokenProvider->shouldReceive('getToken')->andReturn('test-jwt-token');
        $this->setPrivateProperty($service, 'tokenProvider', $tokenProvider);
        $this->setPrivateProperty($service, 'httpClient', $client);
        $this->setPrivateProperty($service, 'httpClientCreatedAt', time());

        return $service;
    }

    private function running(): MockResponse
    {
        return new MockResponse(json_encode([
            'code' => '333334',
            'message' => 'Asynchronous execution in progress.',
            'statementHandle' => self::STATEMENT_ID,
        ]), ['http_code' => 202]);
    }

    private function executed(): MockResponse
    {
        return new MockResponse(json_encode([
            'code' => '090001',
            'message' => 'Statement executed successfully.',
            'statementHandle' => self::STATEMENT_ID,
            'data' => [['1']],
            'resultSetMetaData' => [
                'numRows' => 1,
                'partitionInfo' => [['rowCount' => 1]],
                'rowType' => [['name' => '1', 'type' => 'fixed']],
            ],
            'createdOn' => time(),
        ]), ['http_code' => 200]);
    }
}
