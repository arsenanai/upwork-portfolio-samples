<?php

declare(strict_types=1);

require_once dirname(__DIR__) . '/src/Support/Autoloader.php';

use App\Ai\AiTriageClient;
use App\Database\TicketRepository;
use App\Queue\TriageWorker;

$dbFile = getenv('TRIAGE_DB_PATH') ?: dirname(__DIR__) . '/storage/triage.sqlite';
$dir = dirname($dbFile);
if (!is_dir($dir)) {
    mkdir($dir, 0775, true);
}

$repo = new TicketRepository('sqlite:' . $dbFile);
$ai = new AiTriageClient(apiKey: getenv('OPENAI_API_KEY') ?: null);
$worker = new TriageWorker($repo, $ai, maxAttempts: 3, baseBackoffSeconds: 2);

$once = in_array('--once', $argv, true);
echo "[php-ai-triage worker] started (once=" . ($once ? 'true' : 'false') . ")\n";

do {
    $summary = $worker->runBatch(10);
    if ($summary['claimed'] > 0 || $once) {
        echo sprintf(
            "[%s] claimed=%d completed=%d failed=%d\n",
            gmdate('H:i:s'),
            $summary['claimed'],
            $summary['completed'],
            $summary['failed'],
        );
    }
    if ($once) {
        break;
    }
    sleep(1);
} while (true);
