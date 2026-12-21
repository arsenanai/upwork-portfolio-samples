<?php

declare(strict_types=1);

require_once dirname(__DIR__) . '/src/Support/Autoloader.php';

use App\Ai\AiTriageClient;
use App\Database\TicketRepository;
use App\Http\Router;
use App\Queue\TriageWorker;

$dbFile = getenv('TRIAGE_DB_PATH') ?: dirname(__DIR__) . '/storage/triage.sqlite';
$dir = dirname($dbFile);
if (!is_dir($dir)) {
    mkdir($dir, 0775, true);
}

$repo = new TicketRepository('sqlite:' . $dbFile);
$ai = new AiTriageClient(
    apiKey: getenv('OPENAI_API_KEY') ?: null,
    baseUrl: getenv('OPENAI_BASE_URL') ?: 'https://api.openai.com/v1',
    model: getenv('OPENAI_MODEL') ?: 'gpt-4o-mini',
);
$worker = new TriageWorker($repo, $ai, maxAttempts: 3, baseBackoffSeconds: 2);
$router = new Router($repo, $worker);

$method = $_SERVER['REQUEST_METHOD'] ?? 'GET';
$uri = $_SERVER['REQUEST_URI'] ?? '/';
$rawBody = file_get_contents('php://input') ?: '';

$response = $router->dispatch($method, $uri, $rawBody);

http_response_code($response['status']);
foreach ($response['headers'] as $name => $value) {
    header("{$name}: {$value}");
}
echo $response['body'];
