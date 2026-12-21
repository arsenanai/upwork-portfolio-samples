<?php

declare(strict_types=1);

namespace App\Queue;

use App\Ai\AiTriageClient;
use App\Database\TicketRepository;

/**
 * Processes queued AI triage jobs with exponential backoff and dead-letter isolation.
 */
final class TriageWorker
{
    public function __construct(
        private readonly TicketRepository $repo,
        private readonly AiTriageClient $ai,
        private readonly int $maxAttempts = 3,
        private readonly int $baseBackoffSeconds = 2,
    ) {
    }

    /**
     * Claims and processes up to $batchSize ready jobs. Returns summary counts.
     *
     * @return array{claimed: int, completed: int, failed: int}
     */
    public function runBatch(int $batchSize = 10): array
    {
        $batch = $this->repo->claimReadyBatch($batchSize);
        $completed = 0;
        $failed = 0;

        foreach ($batch as $job) {
            $startedNs = hrtime(true);
            try {
                $result = $this->ai->classify(
                    (string) $job['channel'],
                    (string) $job['subject'],
                    (string) $job['body'],
                );
                $latencyMs = max(1, (int) round((hrtime(true) - $startedNs) / 1_000_000));
                $this->repo->markCompleted((string) $job['id'], $result, $latencyMs);
                $completed++;
            } catch (\Throwable $e) {
                $attempts = (int) $job['attempts'];
                $backoff = $this->baseBackoffSeconds * (1 << max(0, $attempts - 1));
                $this->repo->markRetryOrDeadLetter(
                    (string) $job['id'],
                    $attempts,
                    $this->maxAttempts,
                    $e->getMessage(),
                    $backoff,
                );
                $failed++;
            }
        }

        return [
            'claimed' => count($batch),
            'completed' => $completed,
            'failed' => $failed,
        ];
    }
}
