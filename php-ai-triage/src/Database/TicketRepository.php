<?php

declare(strict_types=1);

namespace App\Database;

use App\Domain\TriageResult;
use App\Domain\TriageStatus;
use PDO;

/**
 * SQLite WAL persistence for inbound tickets and async queue state.
 */
final class TicketRepository
{
    private PDO $pdo;

    public function __construct(string $dsn)
    {
        $this->pdo = new PDO($dsn, null, null, [
            PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION,
            PDO::ATTR_DEFAULT_FETCH_MODE => PDO::FETCH_ASSOC,
        ]);
        $this->migrate();
    }

    private function migrate(): void
    {
        $this->pdo->exec('PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 5000;');
        $this->pdo->exec(
            'CREATE TABLE IF NOT EXISTS tickets (
                id TEXT PRIMARY KEY,
                idempotency_key TEXT UNIQUE,
                channel TEXT NOT NULL,
                sender TEXT NOT NULL,
                subject TEXT NOT NULL,
                body TEXT NOT NULL,
                status TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                available_at INTEGER NOT NULL,
                triage_json TEXT,
                last_error TEXT,
                latency_ms INTEGER,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_tickets_status_avail ON tickets(status, available_at);'
        );
    }

    /**
     * @return array{id: string, status: string, duplicate: bool}
     */
    public function enqueue(
        string $channel,
        string $sender,
        string $subject,
        string $body,
        ?string $idempotencyKey = null,
    ): array {
        if ($idempotencyKey !== null && $idempotencyKey !== '') {
            $stmt = $this->pdo->prepare('SELECT id, status FROM tickets WHERE idempotency_key = :key LIMIT 1');
            $stmt->execute([':key' => $idempotencyKey]);
            $existing = $stmt->fetch();
            if ($existing !== false) {
                return [
                    'id' => (string) $existing['id'],
                    'status' => (string) $existing['status'],
                    'duplicate' => true,
                ];
            }
        }

        $id = bin2hex(random_bytes(8));
        $nowIso = gmdate('c');
        $nowTs = time();

        $stmt = $this->pdo->prepare(
            'INSERT INTO tickets (id, idempotency_key, channel, sender, subject, body, status, attempts, available_at, created_at, updated_at)
             VALUES (:id, :idem, :channel, :sender, :subject, :body, :status, 0, :avail, :now, :now)'
        );
        $stmt->execute([
            ':id' => $id,
            ':idem' => ($idempotencyKey === '') ? null : $idempotencyKey,
            ':channel' => $channel,
            ':sender' => $sender,
            ':subject' => $subject,
            ':body' => $body,
            ':status' => TriageStatus::Queued->value,
            ':avail' => $nowTs,
            ':now' => $nowIso,
        ]);

        return [
            'id' => $id,
            'status' => TriageStatus::Queued->value,
            'duplicate' => false,
        ];
    }

    /**
     * Atomically claims up to $limit ready jobs (`queued` or `retrying` with available_at <= now).
     *
     * @return list<array<string, mixed>>
     */
    public function claimReadyBatch(int $limit = 10): array
    {
        $nowTs = time();
        $nowIso = gmdate('c');

        $this->pdo->beginTransaction();
        try {
            $stmt = $this->pdo->prepare(
                "SELECT * FROM tickets
                 WHERE status IN ('queued', 'retrying') AND available_at <= :now
                 ORDER BY rowid ASC
                 LIMIT :lim"
            );
            $stmt->bindValue(':now', $nowTs, PDO::PARAM_INT);
            $stmt->bindValue(':lim', $limit, PDO::PARAM_INT);
            $stmt->execute();
            $rows = $stmt->fetchAll();

            $update = $this->pdo->prepare(
                "UPDATE tickets SET status = 'processing', attempts = attempts + 1, updated_at = :iso WHERE id = :id"
            );
            foreach ($rows as &$row) {
                $update->execute([':iso' => $nowIso, ':id' => $row['id']]);
                $row['attempts'] = (int) $row['attempts'] + 1;
                $row['status'] = TriageStatus::Processing->value;
            }
            unset($row);

            $this->pdo->commit();
            return $rows;
        } catch (\Throwable $e) {
            $this->pdo->rollBack();
            throw $e;
        }
    }

    public function markCompleted(string $id, TriageResult $result, int $latencyMs): void
    {
        $stmt = $this->pdo->prepare(
            "UPDATE tickets
             SET status = 'completed', triage_json = :triage, last_error = NULL, latency_ms = :lat, updated_at = :now
             WHERE id = :id"
        );
        $stmt->execute([
            ':triage' => json_encode($result->toArray(), JSON_THROW_ON_ERROR),
            ':lat' => $latencyMs,
            ':now' => gmdate('c'),
            ':id' => $id,
        ]);
    }

    public function markRetryOrDeadLetter(string $id, int $attempts, int $maxAttempts, string $error, int $backoffSeconds): void
    {
        $isDead = $attempts >= $maxAttempts;
        $nextStatus = $isDead ? TriageStatus::DeadLetter->value : TriageStatus::Retrying->value;
        $nextAvail = $isDead ? time() : (time() + $backoffSeconds);

        $stmt = $this->pdo->prepare(
            'UPDATE tickets
             SET status = :status, available_at = :avail, last_error = :err, updated_at = :now
             WHERE id = :id'
        );
        $stmt->execute([
            ':status' => $nextStatus,
            ':avail' => $nextAvail,
            ':err' => mb_substr($error, 0, 500),
            ':now' => gmdate('c'),
            ':id' => $id,
        ]);
    }

    /**
     * @return list<array<string, mixed>>
     */
    public function listRecent(int $limit = 25): array
    {
        $stmt = $this->pdo->prepare('SELECT * FROM tickets ORDER BY rowid DESC LIMIT :lim');
        $stmt->bindValue(':lim', max(1, min(100, $limit)), PDO::PARAM_INT);
        $stmt->execute();
        $rows = $stmt->fetchAll();

        foreach ($rows as &$row) {
            $row['triage'] = is_string($row['triage_json']) && $row['triage_json'] !== ''
                ? json_decode($row['triage_json'], true)
                : null;
            unset($row['triage_json']);
        }
        return $rows;
    }

    /**
     * @return array<string, mixed>|null
     */
    public function findById(string $id): ?array
    {
        $stmt = $this->pdo->prepare('SELECT * FROM tickets WHERE id = :id LIMIT 1');
        $stmt->execute([':id' => $id]);
        $row = $stmt->fetch();
        if ($row === false) {
            return null;
        }
        $row['triage'] = is_string($row['triage_json']) && $row['triage_json'] !== ''
            ? json_decode($row['triage_json'], true)
            : null;
        unset($row['triage_json']);
        return $row;
    }

    /**
     * @return array<string, int|float>
     */
    public function metrics(): array
    {
        $counts = [
            'total' => 0,
            'queued' => 0,
            'processing' => 0,
            'completed' => 0,
            'retrying' => 0,
            'dead_letter' => 0,
        ];

        $rows = $this->pdo->query('SELECT status, COUNT(*) AS c FROM tickets GROUP BY status')->fetchAll();
        foreach ($rows as $r) {
            $c = (int) $r['c'];
            $counts['total'] += $c;
            $st = (string) $r['status'];
            if (array_key_exists($st, $counts)) {
                $counts[$st] = $c;
            }
        }

        $avg = $this->pdo->query("SELECT AVG(latency_ms) FROM tickets WHERE status = 'completed'")->fetchColumn();
        $counts['avg_latency_ms'] = $avg !== false && $avg !== null ? round((float) $avg, 1) : 0.0;

        return $counts;
    }
}
