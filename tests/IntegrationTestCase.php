<?php

declare(strict_types=1);

namespace Phlib\Flysystem\Pdo\Tests;

use PHPUnit\Framework\TestCase;

abstract class IntegrationTestCase extends TestCase
{
    use IntegrationAdapterTrait;

    /**
     * Lowercase letters and spaces only, so test file content is always detected as text/plain.
     */
    private const RANDOM_CHARACTERS = 'abcdefghijklmnopqrstuvwxyz ';

    protected static array $tempFileSize = [];

    protected static array $tempFiles = [];

    public static function setUpBeforeClass(): void
    {
        parent::setUpBeforeClass();

        if (!getenv('INTEGRATION_ENABLED')) {
            // Integration test not enabled
            return;
        }

        // create files
        $tmpDir = sys_get_temp_dir() . DIRECTORY_SEPARATOR;
        foreach (static::$tempFileSize as $name => $size) {
            $filename = $tmpDir . uniqid('flysystempdo-test-' . $name, true);
            static::fillFile($filename, $size);
            static::$tempFiles[$name] = $filename;
        }
    }

    public static function tearDownAfterClass(): void
    {
        foreach (static::$tempFiles as $file) {
            if (!empty($file) && is_file($file)) {
                unlink($file);
            }
        }

        parent::tearDownAfterClass();
    }

    private static function fillFile($filename, $sizeKb): void
    {
        // The content must always be detected as text/plain. Random characters can look like the start of another
        // format to libmagic (e.g. HP-GL, troff, PBM), so start with a fixed plain text line, then use only random
        // lowercase letters and spaces, with no newlines or punctuation.
        $header = "flysystem-pdo test file\n";
        $chunkSize = 1024;
        $handle = fopen($filename, 'wb+');
        for ($i = 0; $i < $sizeKb; $i += $chunkSize) {
            $chunk = ($i === 0) ? $header : '';
            $chunk .= static::randomString($chunkSize - strlen($chunk));
            fwrite($handle, $chunk);
        }
        fclose($handle);
    }

    private static function randomString(int $length): string
    {
        $end = strlen(self::RANDOM_CHARACTERS) - 1;

        $string = '';
        for ($i = 0; $i < $length; $i++) {
            $string .= self::RANDOM_CHARACTERS[random_int(0, $end)];
        }
        return $string;
    }

    protected function setUp(): void
    {
        if (!getenv('INTEGRATION_ENABLED')) {
            static::markTestSkipped();
        }

        parent::setUp();

        self::setUpAdapter();
    }

    final protected static function assertRowCount(int $expectedCount, string $tableName, string $message = ''): void
    {
        $sql = 'SELECT COUNT(*) FROM ' . $tableName;
        $rowCount = (int) static::getTestDbAdapter()->query($sql)->fetchColumn();

        static::assertSame($expectedCount, $rowCount, $message);
    }
}
