<?php
declare(strict_types=1);

namespace MonkeysLegion\Query\Safety;

use RuntimeException;

/**
 * MonKeysLegion Framework — Query Package
 *
 * Thrown when the QuerySafetyGuard detects a potential SQL injection.
 *
 * @copyright 2026 MonkeysCloud Team
 * @license   MIT
 */
final class QuerySafetyException extends RuntimeException
{
    public function __construct(string $message, int $code = 0, ?\Throwable $previous = null)
    {
        parent::__construct($message, $code, $previous);
    }
}
