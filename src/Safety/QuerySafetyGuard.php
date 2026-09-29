<?php
declare(strict_types=1);

namespace MonkeysLegion\Query\Safety;

/**
 * MonKeysLegion Framework — Query Package
 *
 * Guards against SQL injection in raw SQL fragments.
 *
 * Detects patterns that indicate un-parameterized variable interpolation:
 *  • Direct $_GET / $_POST / $_REQUEST / $_COOKIE usage
 *  • Variable concatenation patterns ($var inside string)
 *  • String interpolation without parameter binding
 *
 * Allows safe patterns:
 *  • RawExpression with explicit bindings (positional ? placeholders)
 *  • Named parameters (:param)
 *
 * @copyright 2026 MonKeysCloud Team
 * @license   MIT
 */
final class QuerySafetyGuard
{
    /**
     * Patterns that indicate potential SQL injection.
     */
    private const array DANGEROUS_PATTERNS = [
        '/\$_GET\b/',
        '/\$_POST\b/',
        '/\$_REQUEST\b/',
        '/\$_COOKIE\b/',
        '/\$_SERVER\b/',
        '/\$_FILES\b/',
    ];

    /**
     * Patterns that indicate variable interpolation in SQL.
     * Matches PHP variables ($var, ${var}) inside the SQL string.
     */
    private const string INTERPOLATION_PATTERN = '/\$[a-zA-Z_\x80-\xff][a-zA-Z0-9_\x80-\xff]*/';

    /**
     * @param bool $rejectInterpolation If true, reject SQL with variable interpolation.
     */
    public function __construct(
        private readonly bool $rejectInterpolation = true,
    ) {}

    /**
     * Check a raw SQL fragment for injection patterns.
     *
     * @param string $sql The raw SQL to check.
     *
     * @throws QuerySafetyException If dangerous patterns are detected.
     */
    public function checkRawSql(string $sql): void
    {
        // Check for superglobal usage — always rejected.
        foreach (self::DANGEROUS_PATTERNS as $pattern) {
            if (preg_match($pattern, $sql)) {
                throw new QuerySafetyException(
                    'SQL contains direct superglobal access. Use parameterized queries instead. ' .
                    'Detected pattern matching: ' . $pattern
                );
            }
        }

        // Check for variable interpolation (if enabled).
        if ($this->rejectInterpolation && preg_match(self::INTERPOLATION_PATTERN, $sql)) {
            // Allow if the SQL uses ? or :name placeholders alongside variables
            // (the variables would be passed as bindings, not interpolated).
            // But if the SQL string itself contains $var, it's interpolation.
            throw new QuerySafetyException(
                'SQL contains variable interpolation. Use parameterized queries with ? or :name placeholders. ' .
                'Detected variable in SQL fragment.'
            );
        }
    }

    /**
     * Check if a raw SQL fragment is safe.
     *
     * @param string $sql The raw SQL to check.
     *
     * @return bool True if safe, false if dangerous.
     */
    public function isSafe(string $sql): bool
    {
        try {
            $this->checkRawSql($sql);
            return true;
        } catch (QuerySafetyException) {
            return false;
        }
    }
}
