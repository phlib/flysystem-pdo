<?php

declare(strict_types=1);

namespace Phlib\Flysystem\Pdo\Tests;

use League\Flysystem\AdapterInterface;
use League\Flysystem\Config;
use Phlib\Flysystem\Pdo\PdoAdapter;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\Group;

#[Group('integration')]
class IntegrationTest extends IntegrationTestCase
{
    protected static array $tempFileSize = [
        '00B' => 0,
        '10B' => 10,
        '10K' => 10 * 1024,
        'l' => 2 * 1024 * 1024,
    ];

    private PdoAdapter $adapter;

    private Config $emptyConfig;

    private array $tempHandles = [];

    protected function setUp(): void
    {
        parent::setUp();

        $this->adapter = new PdoAdapter(static::getTestDbAdapter());

        $config = [];
        if (static::getDbDriverName() === 'mysql') {
            $config['disable_mysql_buffering'] = true;
        }
        $this->emptyConfig = new Config($config);
    }

    protected function tearDown(): void
    {
        foreach ($this->tempHandles as $tempHandle) {
            if (is_resource($tempHandle)) {
                fclose($tempHandle);
            }
        }

        unset($this->emptyConfig);
        unset($this->adapter);
        parent::tearDown();
    }

    public function testWritingEmptyFile(): void
    {
        $filename = static::$tempFiles['00B'];
        $handle = fopen($filename, 'r');
        $this->adapter->writeStream('/path/to/file.txt', $handle, $this->emptyConfig);
        static::assertRowCount(0, 'flysystem_chunk');
    }

    #[DataProvider('writtenAndReadAreTheSameFileDataProvider')]
    public function testWrittenAndReadAreTheSameFile(
        ?callable $fileCallback,
        string $writeMethod,
        string $readMethod,
        Config $config,
    ): void {
        $filename = static::$tempFiles['10K'];
        $file = is_callable($fileCallback) ? $fileCallback($filename) : $this->createResource($filename);

        $path = '/path/to/file.txt';
        $this->adapter->{$writeMethod}($path, $file, $config);
        $meta = $this->adapter->{$readMethod}($path);

        if (is_resource($file)) {
            rewind($file);
            $file = stream_get_contents($file);
        }
        if (isset($meta['stream'])) {
            $meta['contents'] = stream_get_contents($meta['stream']);
        }

        static::assertSame($file, $meta['contents']);
    }

    public static function writtenAndReadAreTheSameFileDataProvider(): array
    {
        $compressionConfig = new Config([
            'enable_compression' => true,
        ]);
        $uncompressedConfig = new Config([
            'enable_compression' => false,
        ]);
        return [
            [null, 'writeStream', 'readStream', $compressionConfig],
            [null, 'writeStream', 'read', $compressionConfig],
            ['file_get_contents', 'write', 'readStream', $compressionConfig],
            ['file_get_contents', 'write', 'read', $compressionConfig],
            [null, 'writeStream', 'readStream', $uncompressedConfig],
            [null, 'writeStream', 'read', $uncompressedConfig],
            ['file_get_contents', 'write', 'readStream', $uncompressedConfig],
            ['file_get_contents', 'write', 'read', $uncompressedConfig],
        ];
    }

    public function testWrittenAndReadWithExpiryFuture(): void
    {
        $path = '/path/to/file.txt';
        // No microseconds, as the DB stores whole seconds
        $expiry = new \DateTimeImmutable('midnight +2 day');
        $config = new Config([
            'expiry' => $expiry,
        ]);

        $content = sha1(uniqid('Test content'));

        $this->adapter->write($path, $content, $config);
        $actual = $this->adapter->read($path);

        static::assertEquals($expiry, $actual['expiry']);
    }

    public function testWrittenAndReadWithExpiryPast(): void
    {
        $path = '/path/to/file.txt';
        $expiry = new \DateTimeImmutable('-2 day');
        $config = new Config([
            'expiry' => $expiry,
        ]);

        $content = sha1(uniqid('Test content'));

        static::assertFalse($this->adapter->write($path, $content, $config));
        static::assertFalse($this->adapter->read($path));

        // An already-expired file is not stored
        static::assertRowCount(0, 'flysystem_path');
        static::assertRowCount(0, 'flysystem_chunk');
    }

    public function testWriteOverExpiredPath(): void
    {
        $path = '/path/to/file.txt';
        $content1 = sha1(uniqid('Test content 1'));
        $content2 = sha1(uniqid('Test content 2'));

        $this->writeExpiredFile($path, $content1);
        $this->adapter->write($path, $content2, $this->emptyConfig);

        $actual = $this->adapter->read($path);
        static::assertSame($content2, $actual['contents']);
        static::assertArrayNotHasKey('expiry', $actual);

        // The expired file is replaced
        static::assertRowCount(1, 'flysystem_path');
        static::assertRowCount(1, 'flysystem_chunk');
        static::assertSame(0, $this->adapter->deleteExpired());
    }

    public function testPathsAreCaseSensitive(): void
    {
        $this->adapter->write('/path/file.txt', 'lower', $this->emptyConfig);
        $this->adapter->write('/path/FILE.txt', 'upper', $this->emptyConfig);

        static::assertSame('lower', $this->adapter->read('/path/file.txt')['contents']);
        static::assertSame('upper', $this->adapter->read('/path/FILE.txt')['contents']);
        static::assertFalse($this->adapter->has('/path/File.txt'));
        static::assertCount(2, $this->adapter->listContents('/path'));
        static::assertCount(0, $this->adapter->listContents('/PATH'));
    }

    public function testPathIsUnique(): void
    {
        $this->adapter->write('/path/file.txt', 'content', $this->emptyConfig);

        // Flysystem checks a file does not exist before calling the adapter's write(), so this is only possible
        // with direct use of the adapter, or a race between two writers
        try {
            $result = $this->adapter->write('/path/file.txt', 'other', $this->emptyConfig);
            static::assertFalse($result);
        } catch (\PDOException $e) {
            static::assertSame('23000', $e->getCode());
        }
        static::assertRowCount(1, 'flysystem_path');
    }

    public function testWrittenAndReadWithAdditional(): void
    {
        $path = '/path/to/file.txt';
        $additional = [
            uniqid('key1') => sha1(uniqid('value1')),
            uniqid('key2') => sha1(uniqid('value2')),
        ];
        $config = new Config([
            'meta' => $additional,
        ]);

        $content = sha1(uniqid('Test content'));

        $this->adapter->write($path, $content, $config);
        $actual = $this->adapter->read($path);

        static::assertSame($additional, $actual['meta']);
    }

    #[DataProvider('updatedAndReadAreTheSameFileDataProvider')]
    public function testUpdatedAndReadAreTheSameFile(
        ?callable $fileCallback,
        string $updateMethod,
        string $readMethod,
        Config $config,
    ): void {
        $path = '/path/to/file.txt';
        $this->adapter->write($path, file_get_contents(static::$tempFiles['10B']), $this->emptyConfig);

        $filename = static::$tempFiles['10K'];
        $file = is_callable($fileCallback) ? $fileCallback($filename) : $this->createResource($filename);

        $this->adapter->{$updateMethod}($path, $file, $config);
        $meta = $this->adapter->{$readMethod}($path);

        if (is_resource($file)) {
            rewind($file);
            $file = stream_get_contents($file);
        }
        if (isset($meta['stream'])) {
            $meta['contents'] = stream_get_contents($meta['stream']);
        }
        static::assertSame($file, $meta['contents']);
    }

    public static function updatedAndReadAreTheSameFileDataProvider(): array
    {
        $compressionConfig = new Config([
            'enable_compression' => true,
        ]);
        $uncompressedConfig = new Config([
            'enable_compression' => false,
        ]);
        return [
            [null, 'updateStream', 'readStream', $compressionConfig],
            [null, 'updateStream', 'read', $compressionConfig],
            ['file_get_contents', 'update', 'readStream', $compressionConfig],
            ['file_get_contents', 'update', 'read', $compressionConfig],
            [null, 'updateStream', 'readStream', $uncompressedConfig],
            [null, 'updateStream', 'read', $uncompressedConfig],
            ['file_get_contents', 'update', 'readStream', $uncompressedConfig],
            ['file_get_contents', 'update', 'read', $uncompressedConfig],
        ];
    }

    public function testUpdateWhenExpiryFuture(): void
    {
        $path = '/path/to/file.txt';
        // No microseconds, as the DB stores whole seconds
        $expiry = new \DateTimeImmutable('midnight +2 day');
        $config = new Config([
            'expiry' => $expiry,
        ]);

        $content1 = sha1(uniqid('Test content 1'));
        $content2 = sha1(uniqid('Test content 2'));

        $this->adapter->write($path, $content1, $config);

        $this->adapter->update($path, $content2, $this->emptyConfig);

        $actual = $this->adapter->read($path);

        static::assertEquals($expiry, $actual['expiry']);
    }

    public function testUpdateWhenExpiryPast(): void
    {
        $path = '/path/to/file.txt';
        $expiry = new \DateTimeImmutable('-2 day');
        $config = new Config([
            'expiry' => $expiry,
        ]);

        $content1 = sha1(uniqid('Test content 1'));
        $content2 = sha1(uniqid('Test content 2'));

        $this->adapter->write($path, $content1, $config);

        $actual = $this->adapter->update($path, $content2, $this->emptyConfig);

        static::assertFalse($actual);
    }

    public function testUpdateWithExpiryAddToFuture(): void
    {
        $path = '/path/to/file.txt';
        $content = sha1(uniqid('Test content'));

        $this->adapter->write($path, $content, $this->emptyConfig);

        // No microseconds, as the DB stores whole seconds
        $expiry = new \DateTimeImmutable('midnight +2 day');
        $config = new Config([
            'expiry' => $expiry,
        ]);

        $this->adapter->update($path, $content, $config);

        $actual = $this->adapter->read($path);

        static::assertEquals($expiry, $actual['expiry']);
    }

    public function testUpdateWithExpiryAddToPast(): void
    {
        $path = '/path/to/file.txt';
        $content = sha1(uniqid('Test content'));

        $this->adapter->write($path, $content, $this->emptyConfig);

        $expiry = new \DateTimeImmutable('-2 day');
        $config = new Config([
            'expiry' => $expiry,
        ]);

        $actual = $this->adapter->update($path, $content, $config);

        static::assertFalse($actual);
    }

    public function testUpdateWithExpiryChangeToFuture(): void
    {
        $path = '/path/to/file.txt';
        $content = sha1(uniqid('Test content'));

        $expiry1 = new \DateTimeImmutable('+2 day');
        $config1 = new Config([
            'expiry' => $expiry1,
        ]);

        $this->adapter->write($path, $content, $config1);

        $expiry2 = new \DateTimeImmutable('midnight +5 day');
        $config2 = new Config([
            'expiry' => $expiry2,
        ]);

        $this->adapter->update($path, $content, $config2);

        $actual = $this->adapter->read($path);

        static::assertEquals($expiry2, $actual['expiry']);
    }

    public function testUpdateWithExpiryChangeToPast(): void
    {
        $path = '/path/to/file.txt';
        $content = sha1(uniqid('Test content'));

        $expiry1 = new \DateTimeImmutable('+2 day');
        $config1 = new Config([
            'expiry' => $expiry1,
        ]);

        $this->adapter->write($path, $content, $config1);

        $expiry2 = new \DateTimeImmutable('-2 day');
        $config2 = new Config([
            'expiry' => $expiry2,
        ]);

        $actual = $this->adapter->update($path, $content, $config2);

        static::assertFalse($actual);
    }

    public function testUpdateWhenAdditionalSet(): void
    {
        $path = '/path/to/file.txt';
        $additional = [
            uniqid('key1') => sha1(uniqid('value1')),
            uniqid('key2') => sha1(uniqid('value2')),
        ];
        $config = new Config([
            'meta' => $additional,
        ]);

        $content1 = sha1(uniqid('Test content 1'));
        $content2 = sha1(uniqid('Test content 2'));

        $this->adapter->write($path, $content1, $config);

        $this->adapter->update($path, $content2, $this->emptyConfig);

        $actual = $this->adapter->read($path);

        static::assertSame($additional, $actual['meta']);
    }

    public function testUpdateWithAdditionalAdd(): void
    {
        $path = '/path/to/file.txt';
        $content = sha1(uniqid('Test content'));

        $this->adapter->write($path, $content, $this->emptyConfig);

        $additional = [
            uniqid('key1') => sha1(uniqid('value1')),
            uniqid('key2') => sha1(uniqid('value2')),
        ];
        $config = new Config([
            'meta' => $additional,
        ]);

        $this->adapter->update($path, $content, $config);

        $actual = $this->adapter->read($path);

        static::assertSame($additional, $actual['meta']);
    }

    public function testUpdateWithAdditionalChange(): void
    {
        $path = '/path/to/file.txt';
        $content = sha1(uniqid('Test content'));

        $additional1 = [
            uniqid('key1') => sha1(uniqid('value1')),
            uniqid('key2') => sha1(uniqid('value2')),
        ];
        $config1 = new Config([
            'meta' => $additional1,
        ]);

        $this->adapter->write($path, $content, $config1);

        $additional2 = [
            uniqid('key1') => sha1(uniqid('value1')),
            uniqid('key2') => sha1(uniqid('value2')),
        ];
        $config2 = new Config([
            'meta' => $additional2,
        ]);

        $this->adapter->update($path, $content, $config2);

        $actual = $this->adapter->read($path);

        static::assertSame($additional2, $actual['meta']);
    }

    public function testCopyingFile(): void
    {
        $path1 = '/first.txt';
        $path2 = '/second.txt';
        $this->adapter->write($path1, file_get_contents(static::$tempFiles['10B']), $this->emptyConfig);
        $this->adapter->copy($path1, $path2);

        $meta1 = $this->adapter->read($path1);
        $meta2 = $this->adapter->read($path2);

        static::assertSame($meta1['contents'], $meta2['contents']);
    }

    public function testCompressionIsSetOnThePath(): void
    {
        $filename = static::$tempFiles['10B'];
        $file = $this->createResource($filename);
        $path = '/path/to/file.txt';
        $meta = $this->adapter->writeStream($path, $file, new Config([
            'enable_compression' => true,
        ]));

        $sql = "SELECT is_compressed FROM flysystem_path WHERE path_id = {$meta['path_id']}";
        $actual = static::getTestDbAdapter()->query($sql)->fetchColumn();

        static::assertSame(1, $actual);
    }

    public function testCopyingPathMakesAccurateCopy(): void
    {
        $origPath = '/path/to/file.txt';
        $content = file_get_contents(static::$tempFiles['10B']);
        $this->adapter->write($origPath, $content, $this->emptyConfig);

        $copyPath = '/path/to/copy.txt';
        $this->adapter->copy($origPath, $copyPath);

        $select = 'SELECT type, mimetype, visibility, size, is_compressed FROM flysystem_path WHERE path = "%s"';
        $origDataSet = static::getTestDbAdapter()->query(sprintf($select, $origPath))->fetchAll();
        $copyDataSet = static::getTestDbAdapter()->query(sprintf($select, $copyPath))->fetchAll();

        static::assertSame($origDataSet, $copyDataSet);
    }

    public function testCopyingPathMakesAccurateCopyOfChunks(): void
    {
        $origPath = '/path/to/file.txt';
        $content = file_get_contents(static::$tempFiles['10B']);
        $uncompressedConfig = new Config([
            'enable_compression' => false,
        ]);
        $this->adapter->write($origPath, $content, $uncompressedConfig);

        $copyPath = '/path/to/copy.txt';
        $this->adapter->copy($origPath, $copyPath);

        $select = 'SELECT chunk_no, content FROM flysystem_chunk JOIN flysystem_path USING (path_id) WHERE path = "%s"';
        $origDataSet = static::getTestDbAdapter()->query(sprintf($select, $origPath))->fetchAll();
        $copyDataSet = static::getTestDbAdapter()->query(sprintf($select, $copyPath))->fetchAll();

        static::assertSame($origDataSet, $copyDataSet);
    }

    public function testCopyOverExpiredPath(): void
    {
        $this->writeExpiredFile('/destination.txt', 'old content');
        $this->adapter->write('/source.txt', 'new content', $this->emptyConfig);

        static::assertTrue($this->adapter->copy('/source.txt', '/destination.txt'));

        static::assertSame('new content', $this->adapter->read('/destination.txt')['contents']);
        static::assertRowCount(2, 'flysystem_path');
        static::assertRowCount(2, 'flysystem_chunk');
    }

    public function testRenameFile(): void
    {
        $path1 = '/first.txt';
        $path2 = '/second.txt';

        $testContent = file_get_contents(static::$tempFiles['10B']);

        $this->adapter->write($path1, $testContent, $this->emptyConfig);

        // Check successfully written, first
        $actualOld = $this->adapter->read($path1);
        static::assertSame($testContent, $actualOld['contents']);

        // Perform rename; check original path is now missing and new path is present
        $this->adapter->rename($path1, $path2);

        $actual1New = $this->adapter->read($path1);
        $actual2New = $this->adapter->read($path2);

        static::assertFalse($actual1New);
        static::assertSame($testContent, $actual2New['contents']);
    }

    public function testRenameOverExpiredPath(): void
    {
        $this->writeExpiredFile('/destination.txt', 'old content');
        $this->adapter->write('/source.txt', 'new content', $this->emptyConfig);

        static::assertTrue($this->adapter->rename('/source.txt', '/destination.txt'));

        static::assertSame('new content', $this->adapter->read('/destination.txt')['contents']);
        static::assertRowCount(1, 'flysystem_path');
        static::assertRowCount(1, 'flysystem_chunk');
    }

    #[DataProvider('dataRenameDirectory')]
    public function testRenameDirectory(bool $withDir): void
    {
        $oldDir = 'some/dir';
        $newDir = 'new/dir';

        $path1Old = $oldDir . '/first.txt';
        $path2Old = $oldDir . '/second.txt';
        $path1New = $newDir . '/first.txt';
        $path2New = $newDir . '/second.txt';
        $path3 = 'different/third.txt';

        $testContent = file_get_contents(static::$tempFiles['10B']);

        if ($withDir) {
            // Write and verify the starting directory
            $this->adapter->createDir($oldDir, $this->emptyConfig);
            $actualDir = $this->adapter->read($oldDir);
            static::assertSame('dir', $actualDir['type']);
            static::assertSame($oldDir, $actualDir['path']);
        }

        // Write and verify the starting files
        $this->adapter->write($path1Old, $testContent, $this->emptyConfig);
        $this->adapter->write($path2Old, $testContent, $this->emptyConfig);
        $this->adapter->write($path3, $testContent, $this->emptyConfig);

        $actual1 = $this->adapter->read($path1Old);
        $actual2 = $this->adapter->read($path2Old);
        $actual3 = $this->adapter->read($path3);

        static::assertSame($testContent, $actual1['contents']);
        static::assertSame($testContent, $actual2['contents']);
        static::assertSame($testContent, $actual3['contents']);

        // Perform rename; check original paths are now missing and new paths are present
        $this->adapter->rename($oldDir, $newDir);

        if ($withDir) {
            // Write and verify the starting directory
            $actualOldDir = $this->adapter->read($oldDir);
            $actualNewDir = $this->adapter->read($newDir);
            static::assertFalse($actualOldDir);
            static::assertSame($newDir, $actualNewDir['path']);
        }

        $actual1Old = $this->adapter->read($path1Old);
        $actual2Old = $this->adapter->read($path2Old);
        static::assertFalse($actual1Old);
        static::assertFalse($actual2Old);

        $actual1New = $this->adapter->read($path1New);
        $actual2New = $this->adapter->read($path2New);
        static::assertSame($testContent, $actual1New['contents']);
        static::assertSame($testContent, $actual2New['contents']);

        // Validation; check different path is not affected
        $actual3Old = $this->adapter->read($path3);
        static::assertSame($testContent, $actual3Old['contents']);
    }

    public static function dataRenameDirectory(): array
    {
        return [
            'withDirectory' => [true],
            'withoutDirectory' => [false],
        ];
    }

    public function testRenameDirectoryOverExpiredPath(): void
    {
        $this->writeExpiredFile('/destination/file.txt', 'old content');
        $this->adapter->write('/source/file.txt', 'new content', $this->emptyConfig);

        static::assertTrue($this->adapter->rename('/source', '/destination'));

        static::assertSame('new content', $this->adapter->read('/destination/file.txt')['contents']);
        static::assertRowCount(1, 'flysystem_path');
    }

    #[DataProvider('pathsDataProvider')]
    public function testAddingPaths(array $paths, int $expectedRows): void
    {
        foreach ($paths as $path) {
            if ($path['type'] === 'dir') {
                $this->adapter->createDir($path['name'], $this->emptyConfig);
            } else {
                $this->adapter->write($path['name'], '', $this->emptyConfig);
            }
        }
        static::assertRowCount($expectedRows, 'flysystem_path');
    }

    #[DataProvider('pathsDataProvider')]
    public function testListContentsMeetsExpectedOutput(array $paths, int $expectedRows): void
    {
        foreach ($paths as $path) {
            if ($path['type'] === 'dir') {
                $this->adapter->createDir($path['name'], $this->emptyConfig);
            } else {
                $this->adapter->write($path['name'], '', $this->emptyConfig);
            }
        }

        // extraneous data to throw off the listings
        $this->adapter->createDir('/not/this', $this->emptyConfig);
        $this->adapter->createDir('/not/that', $this->emptyConfig);
        $this->adapter->write('/not/this/too.txt', '', $this->emptyConfig);

        static::assertCount($expectedRows, $this->adapter->listContents('/test', true));
    }

    public static function pathsDataProvider(): array
    {
        $dir1 = [
            'type' => 'dir',
            'name' => '/test',
        ];
        $dir2 = [
            'type' => 'dir',
            'name' => '/test/sub1',
        ];
        $dir3 = [
            'type' => 'dir',
            'name' => '/test/sub2',
        ];
        $file1 = [
            'type' => 'file',
            'name' => '/test/file1.txt',
        ];
        $file2 = [
            'type' => 'file',
            'name' => '/test/file2.txt',
        ];
        $file3 = [
            'type' => 'file',
            'name' => '/test/file3.txt',
        ];

        return [
            [[$dir1], 1],
            [[$dir1, $dir2], 2],
            [[$dir1, $dir2, $dir3], 3],
            [[$file1], 1],
            [[$file1, $file2], 2],
            [[$file1, $file2, $file3], 3],
            [[$dir1, $file1], 2],
            [[$dir1, $file1, $file2], 3],
            [[$dir1, $dir2, $file1], 3],
            [[$dir1, $dir2, $dir3, $file1, $file2, $file3], 6],
        ];
    }

    public function testListContentsExcludesExpired(): void
    {
        $configFuture = new Config([
            'expiry' => new \DateTimeImmutable('+2 day'),
        ]);

        $this->writeExpiredFile('/path/expiry-past.txt', 'Test content');
        $this->adapter->write('/path/expiry-future.txt', 'Test content', $configFuture);
        $this->adapter->write('/path/expiry-none.txt', 'Test content', $this->emptyConfig);

        $expected = [
            '/path/expiry-future.txt',
            '/path/expiry-none.txt',
        ];

        foreach (['/path', ''] as $directory) {
            $actual = array_column($this->adapter->listContents($directory, true), 'path');
            sort($actual);
            static::assertSame($expected, $actual);
        }
    }

    public function testListContentsExcludesSimilarPaths(): void
    {
        $this->adapter->write('/path/file.txt', 'content', $this->emptyConfig);
        $this->adapter->write('/path/sub/file.txt', 'content', $this->emptyConfig);
        // Sorts between '/path/' and '/path0'
        $this->adapter->write('/path/~file.txt', 'content', $this->emptyConfig);
        // Sorts before '/path/'
        $this->adapter->write('/path-other/file.txt', 'content', $this->emptyConfig);
        $this->adapter->write('/path.txt', 'content', $this->emptyConfig);
        // Sorts after '/path0'
        $this->adapter->write('/path0/file.txt', 'content', $this->emptyConfig);
        $this->adapter->write('/pathx/file.txt', 'content', $this->emptyConfig);
        // Not treated as wildcards
        $this->adapter->write('/p_th/file.txt', 'content', $this->emptyConfig);
        $this->adapter->write('/p%th/file.txt', 'content', $this->emptyConfig);

        $actual = array_column($this->adapter->listContents('/path', true), 'path');
        sort($actual);
        static::assertSame([
            '/path/file.txt',
            '/path/sub/file.txt',
            '/path/~file.txt',
        ], $actual);

        static::assertSame(['/p_th/file.txt'], array_column($this->adapter->listContents('/p_th'), 'path'));
    }

    public function testCreateDirectoryWithAdditional(): void
    {
        $path = '/new/directory';
        $additional = [
            uniqid('key1') => sha1(uniqid('value1')),
            uniqid('key2') => sha1(uniqid('value2')),
        ];
        $config = new Config([
            'meta' => $additional,
        ]);

        $this->adapter->createDir($path, $config);
        $actual = $this->adapter->read($path);

        static::assertSame($additional, $actual['meta']);
    }

    public function testCreateDirOverExpiredPath(): void
    {
        $this->writeExpiredFile('/path', 'old content');

        static::assertNotFalse($this->adapter->createDir('/path', $this->emptyConfig));

        static::assertSame('dir', $this->adapter->getMetadata('/path')['type']);
        static::assertRowCount(1, 'flysystem_path');
        static::assertRowCount(0, 'flysystem_chunk');
    }

    public function testCreateDirIsIdempotent(): void
    {
        $first = $this->adapter->createDir('/path', $this->emptyConfig);
        $second = $this->adapter->createDir('/path', $this->emptyConfig);

        static::assertSame($first['path_id'], $second['path_id']);
        static::assertRowCount(1, 'flysystem_path');
    }

    public function testCreateDirWhereFileExists(): void
    {
        $this->adapter->write('/path', 'content', $this->emptyConfig);

        static::assertFalse($this->adapter->createDir('/path', $this->emptyConfig));
        static::assertSame('file', $this->adapter->getMetadata('/path')['type']);
    }

    public function testDeletingDirectoryClearsAllFiles(): void
    {
        $this->adapter->createDir('/test', $this->emptyConfig);
        $this->adapter->write('/test/file.txt', '', $this->emptyConfig);

        static::assertRowCount(2, 'flysystem_path');
        $this->adapter->deleteDir('/test');
        static::assertRowCount(0, 'flysystem_path');
    }

    public function testDeletingFileClearsAllChunks(): void
    {
        $file = file_get_contents(static::$tempFiles['l']);
        $this->adapter->write('/test.txt', $file, $this->emptyConfig);

        static::assertRowCount(2, 'flysystem_chunk');
        $this->adapter->delete('/test.txt');
        static::assertRowCount(0, 'flysystem_chunk');
    }

    public function testReadingNonExistentPath(): void
    {
        static::assertFalse($this->adapter->read('/path/does/not/exist.txt'));
    }

    public function testReadingStreamForNonExistentPath(): void
    {
        static::assertFalse($this->adapter->readStream('/path/does/not/exist.txt'));
    }

    public function testHasForNonExistentPath(): void
    {
        static::assertFalse($this->adapter->has('/path/does/not/exist.txt'));
    }

    public function testHasForExistingPath(): void
    {
        $path = '/this/path/does/exist.txt';
        $this->adapter->write($path, 'some text', $this->emptyConfig);
        static::assertTrue($this->adapter->has($path));
    }

    public function testHasWithExpiryPast(): void
    {
        $path = '/path/to/file.txt';
        $this->writeExpiredFile($path, 'Test content');

        static::assertFalse($this->adapter->has($path));
        static::assertFalse($this->adapter->getMetadata($path));
    }

    public function testCopyingNonExistentPath(): void
    {
        static::assertFalse($this->adapter->copy('/this/does/not/exist.txt', '/my/new/path.txt'));
    }

    public function testSettingVisibility(): void
    {
        $path = '/test.txt';
        $config = new Config([
            'visibility' => AdapterInterface::VISIBILITY_PUBLIC,
        ]);
        $meta = $this->adapter->write($path, 'Some Content', $config);

        $this->adapter->setVisibility($path, AdapterInterface::VISIBILITY_PRIVATE);

        $select = "SELECT visibility FROM flysystem_path WHERE path_id = {$meta['path_id']}";
        $actual = static::getTestDbAdapter()->query($select)->fetchColumn();

        static::assertSame(AdapterInterface::VISIBILITY_PRIVATE, $actual);
    }

    public function testGetMetadata(): void
    {
        $path = '/path/to/file.txt';
        $contents = file_get_contents(static::$tempFiles['10K']);
        $timestamp = time();

        $this->adapter->write($path, $contents, $this->emptyConfig);
        $actual = $this->adapter->getMetadata($path);

        $expected = [
            'path_id' => 1,
            'type' => 'file',
            'path' => $path,
            'timestamp' => $timestamp,
            'mimetype' => 'text/plain',
            'size' => strlen($contents),
            'visibility' => AdapterInterface::VISIBILITY_PUBLIC,
        ];
        static::assertSame($expected, $actual);

        // individual attributes
        static::assertSame([
            'size' => strlen($contents),
        ], $this->adapter->getSize($path));

        static::assertSame([
            'mimetype' => 'text/plain',
        ], $this->adapter->getMimetype($path));

        static::assertSame([
            'timestamp' => $timestamp,
        ], $this->adapter->getTimestamp($path));

        static::assertSame([
            'visibility' => AdapterInterface::VISIBILITY_PUBLIC,
        ], $this->adapter->getVisibility($path));
    }

    public function testDeleteExpired(): void
    {
        $content = sha1(uniqid('Test content'));

        // File with no expiry
        $pathNone = '/path/with/expiry-none.txt';
        $this->adapter->write($pathNone, $content, $this->emptyConfig);

        // File with past expiry
        $pathPast = '/path/with/expiry-past.txt';
        $this->writeExpiredFile($pathPast, $content);

        // File with future expiry
        $pathFuture = '/path/with/expiry-future.txt';
        $expiryFuture = new \DateTimeImmutable('+2 day');
        $configFuture = new Config([
            'expiry' => $expiryFuture,
        ]);
        $this->adapter->write($pathFuture, $content, $configFuture);

        // The expired file is excluded from the listing, but still exists in the DB
        $listBefore = $this->adapter->listContents('/path/with');
        static::assertCount(2, $listBefore);
        static::assertRowCount(3, 'flysystem_path');
        // Each file is smaller than the chunk size, so has a single chunk
        static::assertRowCount(3, 'flysystem_chunk');

        static::assertSame(1, $this->adapter->deleteExpired());

        $listAfter = $this->adapter->listContents('/path/with');
        static::assertCount(2, $listAfter);
        static::assertRowCount(2, 'flysystem_path');
        static::assertRowCount(2, 'flysystem_chunk', 'Chunks for the expired file should be deleted');

        // Check it's the expired one that has gone
        $actual = $this->adapter->read($pathPast);
        static::assertFalse($actual);
    }

    /**
     * The adapter does not store a file which is written with an expiry in the past,
     * so write with a future expiry and then move it to the past directly in the DB.
     */
    private function writeExpiredFile(string $path, string $content): void
    {
        $this->adapter->write($path, $content, new Config([
            'expiry' => new \DateTimeImmutable('+2 day'),
        ]));

        $stmt = static::getTestDbAdapter()->prepare('UPDATE flysystem_path SET expiry = :expiry WHERE path = :path');
        $stmt->execute([
            'expiry' => (new \DateTimeImmutable('-2 day'))->format('Y-m-d H:i:s'),
            'path' => $path,
        ]);
    }

    /**
     * @return resource
     */
    private function createResource(string $filename)
    {
        $handle = fopen($filename, 'r');
        $this->tempHandles[] = $handle;
        return $handle;
    }
}
