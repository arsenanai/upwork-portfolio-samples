<?php

declare(strict_types=1);

require_once dirname(__DIR__) . '/src/Support/Autoloader.php';

use App\Ai\AiTriageClient;
use App\Database\TicketRepository;
use App\Domain\TriageResult;
use App\Http\Router;
use App\Queue\TriageWorker;

function assertTrue(bool $cond, string $message): void
{
    if (!$cond) {
        throw new RuntimeException("Assertion failed: {$message}");
    }
}

$passed = 0;

// 1. Strict schema validation rejects invalid LLM output
try {
    TriageResult::fromValidatedArray([
        'intent' => 'unknown_intent',
        'urgency' => 'high',
        'sentiment' => 'neutral',
        'summary' => 'x',
        'recommended_action' => 'y',
        'confidence' => 0.9,
    ], 'test');
    throw new RuntimeException('Expected InvalidArgumentException for bad intent');
} catch (InvalidArgumentException) {
    $passed++;
}

// 2. OpenAI HTTP transport parses structured JSON response safely
$mockAi = new AiTriageClient(
    apiKey: 'fake-key-for-test',
    httpTransport: static fn (): string => json_encode([
        'choices' => [[
            'message' => [
                'content' => json_encode([
                    'intent' => 'sales_lead',
                    'urgency' => 'high',
                    'sentiment' => 'positive',
                    'summary' => 'Enterprise prospect requests API quote.',
                    'recommended_action' => 'Assign to AE immediately',
                    'confidence' => 0.96,
                ]),
            ],
        ]],
    ], JSON_THROW_ON_ERROR),
);
$classified = $mockAi->classify('web', 'Pricing', 'Want enterprise quote');
assertTrue($classified->intent === 'sales_lead', 'intent should be sales_lead');
assertTrue($classified->confidence === 0.96, 'confidence should round-trip');
$passed++;

// 3. Idempotent enqueue + HTTP router + worker completion
$repo = new TicketRepository('sqlite::memory:');
$worker = new TriageWorker($repo, new AiTriageClient(), maxAttempts: 3, baseBackoffSeconds: 0);
$router = new Router($repo, $worker);

$payload = json_encode([
    'channel' => 'email',
    'sender' => 'finance@acme.io',
    'subject' => 'Charged twice on Stripe invoice',
    'body' => 'Our card was charged twice today, please refund ASAP.',
    'idempotency_key' => 'stripe-evt-001',
], JSON_THROW_ON_ERROR);

$r1 = $router->dispatch('POST', '/api/webhooks/triage', $payload);
assertTrue($r1['status'] === 202, 'first enqueue returns 202');
$d1 = json_decode($r1['body'], true);
assertTrue($d1['duplicate'] === false, 'first enqueue is not duplicate');

$r2 = $router->dispatch('POST', '/api/webhooks/triage', $payload);
assertTrue($r2['status'] === 200, 'second enqueue returns 200');
$d2 = json_decode($r2['body'], true);
assertTrue($d2['duplicate'] === true && $d2['id'] === $d1['id'], 'duplicate returns existing ticket id');

$batch = $worker->runBatch(10);
assertTrue($batch['completed'] === 1 && $batch['failed'] === 0, 'worker completes ticket');
$saved = $repo->findById($d1['id']);
assertTrue($saved !== null && $saved['status'] === 'completed', 'ticket marked completed');
assertTrue(($saved['triage']['intent'] ?? '') === 'billing_issue', 'classified as billing_issue');
$passed++;

// 4. Retries and dead-letter transition on repeated AI failure
$failPayload = json_encode([
    'channel' => 'slack',
    'sender' => 'ops@acme.io',
    'subject' => 'Fault test',
    'body' => 'Trigger [simulate_failure]',
    'idempotency_key' => 'fail-001',
], JSON_THROW_ON_ERROR);
$rf = $router->dispatch('POST', '/api/webhooks/triage', $failPayload);
$failId = json_decode($rf['body'], true)['id'];

for ($i = 0; $i < 3; $i++) {
    $worker->runBatch(10);
}
$dead = $repo->findById($failId);
assertTrue($dead !== null && $dead['status'] === 'dead_letter', 'moves to dead_letter after 3 failures');
assertTrue((int) $dead['attempts'] === 3, 'attempts equals maxAttempts=3');
$passed++;

echo "All {$passed} test suites passed.\n";
