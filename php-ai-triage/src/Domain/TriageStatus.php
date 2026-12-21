<?php

declare(strict_types=1);

namespace App\Domain;

enum TriageStatus: string
{
    case Queued = 'queued';
    case Processing = 'processing';
    case Completed = 'completed';
    case Retrying = 'retrying';
    case DeadLetter = 'dead_letter';
}
