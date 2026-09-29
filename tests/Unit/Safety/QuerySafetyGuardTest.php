<?php
declare(strict_types=1);

namespace Tests\Unit\Safety;

use MonkeysLegion\Query\Safety\QuerySafetyException;
use MonkeysLegion\Query\Safety\QuerySafetyGuard;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;

final class QuerySafetyGuardTest extends TestCase
{
    private QuerySafetyGuard $guard;

    protected function setUp(): void
    {
        $this->guard = new QuerySafetyGuard();
    }

    #[Test]
    public function safe_sql_with_placeholders_passes(): void
    {
        $this->guard->checkRawSql('SELECT * FROM users WHERE id = ? AND email = ?');

        $this->expectNotToPerformAssertions();
    }

    #[Test]
    public function safe_sql_with_named_parameters_passes(): void
    {
        $this->guard->checkRawSql('SELECT * FROM users WHERE id = :id AND email = :email');

        $this->expectNotToPerformAssertions();
    }

    #[Test]
    public function safe_sql_without_variables_passes(): void
    {
        $this->guard->checkRawSql('SELECT * FROM users WHERE active = 1 ORDER BY name ASC');

        $this->expectNotToPerformAssertions();
    }

    #[Test]
    public function superglobal_get_is_rejected(): void
    {
        $this->expectException(QuerySafetyException::class);
        $this->expectExceptionMessage('superglobal');

        $this->guard->checkRawSql('SELECT * FROM users WHERE id = $_GET[id]');
    }

    #[Test]
    public function superglobal_post_is_rejected(): void
    {
        $this->expectException(QuerySafetyException::class);

        $this->guard->checkRawSql('SELECT * FROM users WHERE email = $_POST[email]');
    }

    #[Test]
    public function variable_interpolation_is_rejected(): void
    {
        $this->expectException(QuerySafetyException::class);
        $this->expectExceptionMessage('variable interpolation');

        $this->guard->checkRawSql('SELECT * FROM users WHERE id = $userId');
    }

    #[Test]
    public function variable_interpolation_in_string_is_rejected(): void
    {
        $this->expectException(QuerySafetyException::class);

        // Use single-quoted PHP string so $name is literal in the SQL.
        $this->guard->checkRawSql('SELECT * FROM users WHERE name = \'$name\'');
    }

    #[Test]
    public function is_safe_returns_true_for_safe_sql(): void
    {
        self::assertTrue($this->guard->isSafe('SELECT * FROM users WHERE id = ?'));
    }

    #[Test]
    public function is_safe_returns_false_for_dangerous_sql(): void
    {
        self::assertFalse($this->guard->isSafe('SELECT * FROM users WHERE id = $_GET[id]'));
    }

    #[Test]
    public function interpolation_check_can_be_disabled(): void
    {
        $guard = new QuerySafetyGuard(rejectInterpolation: false);

        // Variable interpolation is allowed when disabled.
        // But superglobals are still rejected.
        $guard->checkRawSql('SELECT * FROM users WHERE id = $userId');

        $this->expectNotToPerformAssertions();
    }

    #[Test]
    public function superglobals_rejected_even_when_interpolation_disabled(): void
    {
        $guard = new QuerySafetyGuard(rejectInterpolation: false);

        $this->expectException(QuerySafetyException::class);

        $guard->checkRawSql('SELECT * FROM users WHERE id = $_REQUEST[id]');
    }
}
