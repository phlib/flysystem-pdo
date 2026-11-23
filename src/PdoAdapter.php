<?php

declare(strict_types=1);

namespace Phlib\Flysystem\Pdo;

use League\Flysystem\AdapterInterface;
use League\Flysystem\Config;
use League\Flysystem\Util;

class PdoAdapter implements AdapterInterface
{
    private const TYPE_DIRECTORY = 'dir';

    private const TYPE_FILE = 'file';

    protected Config $config;

    protected string $pathTable;

    protected string $chunkTable;

    public function __construct(
        protected \PDO $db,
        Config $config = new Config(),
    ) {
        if ($this->db->getAttribute(\PDO::ATTR_ERRMODE) !== \PDO::ERRMODE_EXCEPTION) {
            throw new \InvalidArgumentException(
                'phlib/flysystem-pdo: PDO must use the exception error mode, \PDO::ERRMODE_EXCEPTION',
            );
        }

        $defaultPrefix = 'flysystem';
        $config->setFallback(new Config([
            'table_prefix' => $defaultPrefix,
            'enable_compression' => true,
            'chunk_size' => 1048576, // 1MB chunks, in bytes
            'temp_dir' => sys_get_temp_dir(),
            'disable_mysql_buffering' => true,
        ]));
        $this->config = $config;

        $tablePrefix = trim($this->config->get('table_prefix'));
        if ($tablePrefix === '') {
            $tablePrefix = $defaultPrefix;
        }
        $this->pathTable = "{$tablePrefix}_path";
        $this->chunkTable = "{$tablePrefix}_chunk";

        if ($config->get('disable_mysql_buffering')) {
            $this->db->setAttribute(\PDO::MYSQL_ATTR_USE_BUFFERED_QUERY, false);
        }
    }

    /**
     * @param string $path
     * @param string $contents
     * @return array|false false on failure file meta data on success
     */
    public function write($path, $contents, Config $config)
    {
        // Validates the expiry before copying the contents to a temp file
        if ($this->isExpiryInPast($config)) {
            return false;
        }

        $filename = $this->getTempFilename();
        $resource = $this->getTempResource($filename, $contents);

        return $this->doWrite($path, $filename, $contents, $resource, $config);
    }

    /**
     * @param string   $path
     * @param resource $resource
     * @return array|false false on failure file meta data on success
     */
    public function writeStream($path, $resource, Config $config)
    {
        // Validates the expiry before copying the contents to a temp file
        if ($this->isExpiryInPast($config)) {
            return false;
        }

        $filename = $this->getTempFilename();
        $resource = $this->getTempResource($filename, $resource);

        return $this->doWrite($path, $filename, '', $resource, $config);
    }

    /**
     * @param resource $resource
     * @return array|false
     */
    protected function doWrite(string $path, string $filename, string $contents, $resource, Config $config)
    {
        $enableCompression = (bool) $config->get('enable_compression', $this->config->get('enable_compression'));
        $data = [
            'path' => $path,
            'type' => self::TYPE_FILE,
            'mimetype' => Util::guessMimeType($path, $contents),
            'visibility' => $config->get('visibility', AdapterInterface::VISIBILITY_PUBLIC),
            'size' => filesize($filename),
            'is_compressed' => (int) $enableCompression,
        ];
        $expiry = $this->getConfigExpiry($config);
        if ($expiry !== null) {
            $data['expiry'] = $expiry->format('Y-m-d H:i:s');
        }
        $meta = null;
        if ($config->has('meta')) {
            $meta = $config->get('meta');
            $data['meta'] = json_encode($meta);
        }

        try {
            $this->deleteExpiredPath($path);
            $data['path_id'] = $this->insertPath(
                self::TYPE_FILE,
                $data['path'],
                $data['visibility'],
                $data['mimetype'],
                $data['size'],
                $enableCompression,
                $expiry,
                $meta,
            );
            $this->insertChunks($data['path_id'], $resource, $enableCompression);
        } finally {
            $this->cleanupTemp($resource, $filename);
        }

        $data['update_ts'] = date('Y-m-d H:i:s');
        return $this->normalizeMetadata($data);
    }

    /**
     * @param string $path
     * @param string $contents
     * @return array|false false on failure file meta data on success
     */
    public function update($path, $contents, Config $config)
    {
        // Validate before copying the contents to a temp file
        $this->getConfigExpiry($config);

        $filename = $this->getTempFilename();
        $resource = $this->getTempResource($filename, $contents);

        return $this->doUpdate($path, $filename, $contents, $resource, $config);
    }

    /**
     * @param string   $path
     * @param resource $resource
     * @return array|false false on failure file meta data on success
     */
    public function updateStream($path, $resource, Config $config)
    {
        // Validate before copying the contents to a temp file
        $this->getConfigExpiry($config);

        $filename = $this->getTempFilename();
        $resource = $this->getTempResource($filename, $resource);

        return $this->doUpdate($path, $filename, '', $resource, $config);
    }

    /**
     * @param resource $resource
     * @return array|false
     */
    protected function doUpdate(string $path, string $filename, string $contents, $resource, Config $config)
    {
        $data = $this->findPathData($path);
        if (!is_array($data) || $data['type'] !== self::TYPE_FILE) {
            $this->cleanupTemp($resource, $filename);
            return false;
        }

        $searchKeys = ['size', 'mimetype'];
        $data['size'] = filesize($filename);
        $data['mimetype'] = Util::guessMimeType($data['path'], $contents);
        $expiry = $this->getConfigExpiry($config);
        if ($expiry !== null) {
            $data['expiry'] = $expiry->format('Y-m-d H:i:s');
            $searchKeys[] = 'expiry';
        }
        if ($config->has('meta')) {
            $data['meta'] = json_encode($config->get('meta'));
            $searchKeys[] = 'meta';
        }

        $values = array_intersect_key($data, array_flip($searchKeys));
        $setValues = implode(', ', array_map(function ($field) {
            return "{$field} = :{$field}";
        }, array_keys($values)));

        $update = "UPDATE {$this->pathTable} SET {$setValues} WHERE path_id = :path_id";
        $stmt = $this->db->prepare($update);
        $params = array_merge($values, [
            'path_id' => $data['path_id'],
        ]);
        try {
            $stmt->execute($params);
            $this->deleteChunks($data['path_id']);
            $this->insertChunks($data['path_id'], $resource, (bool) $data['is_compressed']);
        } finally {
            $this->cleanupTemp($resource, $filename);
        }

        if ($this->hasExpired($data)) {
            // Updated with an expiry in the past, so the file is immediately unavailable
            return false;
        }

        $data['update_ts'] = date('Y-m-d H:i:s');
        return $this->normalizeMetadata($data);
    }

    /**
     * @param string $path
     * @param string $newpath
     */
    public function rename($path, $newpath): bool
    {
        $update = "UPDATE {$this->pathTable} SET path = :newpath WHERE path_id = :path_id";
        $stmt = $this->db->prepare($update);

        // rename the primary node first
        $data = $this->findPathData($path);
        if (is_array($data)) {
            $this->deleteExpiredPath($newpath);
            $stmt->execute([
                'newpath' => $newpath,
                'path_id' => $data['path_id'],
            ]);
        }

        // rename all children when it's directory; it may be a directory if no record was found for exact match
        if ($data === false || $data['type'] === self::TYPE_DIRECTORY) {
            $pathLength = strlen($path);
            $listing = $this->listContents($path, true);
            if ($data === false && empty($listing)) {
                // No exact match, no children => it doesn't exist
                return false;
            }
            foreach ($listing as $item) {
                $newItemPath = $newpath . substr($item['path'], $pathLength);
                $this->deleteExpiredPath($newItemPath);
                $stmt->execute([
                    'newpath' => $newItemPath,
                    'path_id' => $item['path_id'],
                ]);
            }
        }

        return true;
    }

    /**
     * @param string $path
     * @param string $newpath
     */
    public function copy($path, $newpath): bool
    {
        $data = $this->findPathData($path);
        if (!is_array($data)) {
            return false;
        }

        $newData = $data;
        $newData['path'] = $newpath;
        unset($newData['path_id']);
        unset($newData['update_ts']);

        $this->deleteExpiredPath($newpath);
        $newData['path_id'] = $this->insertPath(
            $data['type'],
            $newData['path'],
            $data['visibility'],
            $data['mimetype'],
            (int) $data['size'],
            (bool) $data['is_compressed'],
            $data['expiry'] ?? null,
            $data['meta'] ?? null,
        );

        if ($newData['type'] === self::TYPE_FILE) {
            $resource = $this->getChunkResource($data['path_id'], (bool) $data['is_compressed']);
            $this->insertChunks($newData['path_id'], $resource, (bool) $data['is_compressed']);
            $this->cleanupTemp($resource, '');
        }

        return true;
    }

    /**
     * @param string $path
     */
    public function delete($path): bool
    {
        $data = $this->findPathData($path);
        if (!is_array($data) || $data['type'] !== self::TYPE_FILE) {
            return false;
        }

        $this->deletePath($data['path_id']);
        $this->deleteChunks($data['path_id']);

        return true;
    }

    /**
     * @param string $dirname
     */
    public function deleteDir($dirname): bool
    {
        $data = $this->findPathData($dirname);
        if (!is_array($data) || $data['type'] !== self::TYPE_DIRECTORY) {
            return false;
        }

        $listing = $this->listContents($dirname, true);

        foreach ($listing as $item) {
            $this->deletePath($item['path_id']);
            if ($item['type'] === self::TYPE_FILE) {
                $this->deleteChunks($item['path_id']);
            }
        }

        $this->deletePath($data['path_id']);

        return true;
    }

    /**
     * @param string $dirname directory name
     * @return array|false
     */
    public function createDir($dirname, Config $config)
    {
        $existing = $this->findPathData($dirname);
        if (is_array($existing)) {
            // Creating a directory which already exists is successful, but it cannot replace a file
            return $existing['type'] === self::TYPE_DIRECTORY ? $this->normalizeMetadata($existing) : false;
        }

        $this->deleteExpiredPath($dirname);
        $additional = null;
        if ($config->has('meta')) {
            $additional = $config->get('meta');
        }
        $pathId = $this->insertPath(
            self::TYPE_DIRECTORY,
            $dirname,
            null,
            null,
            null,
            true,
            null,
            $additional,
        );

        $data = [
            'type' => self::TYPE_DIRECTORY,
            'path' => $dirname,
            'path_id' => $pathId,
            'update_ts' => date('Y-m-d H:i:s'),
        ];
        if ($additional !== null) {
            $data['meta'] = json_encode($additional);
        }
        return $this->normalizeMetadata($data);
    }

    /**
     * @param string $path
     * @param string $visibility
     * @return array|false file meta data
     */
    public function setVisibility($path, $visibility)
    {
        $update = "UPDATE {$this->pathTable} SET visibility = :visibility WHERE path = :path";
        $data = [
            'visibility' => $visibility,
            'path' => $path,
        ];
        $stmt = $this->db->prepare($update);
        $stmt->execute($data);

        return $this->getMetadata($path);
    }

    /**
     * @param string $path
     */
    public function has($path): bool
    {
        $select = "SELECT 1 FROM {$this->pathTable} WHERE path = :path AND {$this->notExpiredCondition()} LIMIT 1";
        $stmt = $this->db->prepare($select);
        $stmt->execute([
            'path' => $path,
            ...$this->getExpiredConditionBindParams(),
        ]);

        return (bool) $stmt->fetchColumn();
    }

    /**
     * @param string $path
     * @return array|false
     */
    public function read($path)
    {
        $data = $this->findPathData($path);
        if (!is_array($data)) {
            return false;
        }

        $metadata = $this->normalizeMetadata($data);

        if ($data['type'] === self::TYPE_FILE) {
            $resource = $this->getChunkResource($data['path_id'], (bool) $data['is_compressed']);
            $metadata['contents'] = stream_get_contents($resource);
            fclose($resource);
        }

        return $metadata;
    }

    /**
     * @param string $path
     * @return array|false
     */
    public function readStream($path)
    {
        $data = $this->findPathData($path);
        if (!is_array($data)) {
            return false;
        }

        $metadata = $this->normalizeMetadata($data);
        $metadata['stream'] = $this->getChunkResource($metadata['path_id'], (bool) $data['is_compressed']);
        return $metadata;
    }

    /**
     * @return resource
     */
    protected function getChunkResource(int $pathId, bool $isCompressed)
    {
        $resource = fopen('php://temp', 'w+b');
        $compressFilter = null;
        if ($isCompressed) {
            $compressFilter = stream_filter_append($resource, 'zlib.inflate', STREAM_FILTER_WRITE);
        }

        $this->extractChunks($pathId, $resource);

        if (is_resource($compressFilter)) {
            stream_filter_remove($compressFilter);
        }

        return $resource;
    }

    /**
     * @param resource $resource
     */
    protected function extractChunks(int $pathId, $resource): void
    {
        $select = "SELECT content FROM {$this->chunkTable} WHERE path_id = :path_id ORDER BY chunk_no ASC";
        $stmt = $this->db->prepare($select);
        $stmt->execute([
            'path_id' => $pathId,
        ]);
        while ($content = $stmt->fetchColumn()) {
            $contentLength = strlen($content);
            $pointer = 0;
            while ($pointer < $contentLength) {
                $pointer += fwrite($resource, substr($content, $pointer, 1024));
            }
            unset($content);
        }
        rewind($resource);
    }

    /**
     * @param string $directory
     * @param bool   $recursive
     */
    public function listContents($directory = '', $recursive = false): array
    {
        $params = $this->getExpiredConditionBindParams();
        $select = "SELECT * FROM {$this->pathTable} WHERE {$this->notExpiredCondition()}";

        if (!empty($directory)) {
            $select .= " AND (path = :path OR {$this->descendantCondition()})";
            $params['path'] = $directory;
            $params += $this->getDescendantConditionBindParams($directory);
        }

        $stmt = $this->db->prepare($select);
        $stmt->execute($params);

        $rows = $stmt->fetchAll(\PDO::FETCH_ASSOC);
        $rows = array_map($this->normalizeMetadata(...), $rows);
        if ($recursive) {
            $rows = Util::emulateDirectories($rows);
        }
        return $rows;
    }

    /**
     * @param string $path
     * @return array|false
     */
    public function getMetadata($path)
    {
        return $this->normalizeMetadata($this->findPathData($path));
    }

    /**
     * @param string $path
     * @return array|false
     */
    public function getSize($path)
    {
        return $this->getFileMetadataValue($path, 'size');
    }

    /**
     * @param string $path
     * @return array|false
     */
    public function getMimetype($path)
    {
        return $this->getFileMetadataValue($path, 'mimetype');
    }

    /**
     * @param string $path
     * @return array|false
     */
    public function getTimestamp($path)
    {
        return $this->getFileMetadataValue($path, 'timestamp');
    }

    /**
     * @param string $path
     * @return array|false
     */
    public function getVisibility($path)
    {
        return $this->getFileMetadataValue($path, 'visibility');
    }

    /**
     * @return array|false
     */
    protected function findPathData(string $path)
    {
        $select = "SELECT * FROM {$this->pathTable} WHERE path = :path AND {$this->notExpiredCondition()} LIMIT 1";
        $stmt = $this->db->prepare($select);
        $stmt->execute([
            'path' => $path,
            ...$this->getExpiredConditionBindParams(),
        ]);

        $data = $stmt->fetch(\PDO::FETCH_ASSOC);
        if ($data === false) {
            return false;
        }

        $data['path_id'] = (int) $data['path_id'];

        return $data;
    }

    /**
     * @param array|bool $data
     * @return array|bool
     */
    protected function normalizeMetadata($data)
    {
        if (!is_array($data) || empty($data)) {
            return false;
        }

        $meta = [
            'path_id' => (int) $data['path_id'],
            'type' => $data['type'],
            'path' => $data['path'],
            'timestamp' => strtotime($data['update_ts']),
        ];
        if ($this->db->getAttribute(\PDO::ATTR_DRIVER_NAME) === 'sqlite') {
            $meta['timestamp'] = strtotime($data['update_ts'] . ' +00:00');
        }
        if ($data['type'] === self::TYPE_FILE) {
            $meta['mimetype'] = $data['mimetype'];
            $meta['size'] = (int) $data['size'];
            $meta['visibility'] = $data['visibility'];
            if (isset($data['expiry'])) {
                $meta['expiry'] = new \DateTimeImmutable($data['expiry']);
            }
        }

        if (isset($data['meta'])) {
            $meta['meta'] = json_decode($data['meta'], true);
        }

        return $meta;
    }

    /**
     * SQL condition to exclude expired paths; requires the params from getExpiredConditionBindParams().
     */
    private function notExpiredCondition(): string
    {
        return '(expiry IS NULL OR expiry > :now)';
    }

    /**
     * The current time is provided by PHP rather than the DB, to avoid any timezone difference.
     */
    private function getExpiredConditionBindParams(): array
    {
        return [
            'now' => date('Y-m-d H:i:s'),
        ];
    }

    /**
     * A new file with an expiry in the past would be immediately unavailable, so is not stored
     */
    private function isExpiryInPast(Config $config): bool
    {
        $expiry = $this->getConfigExpiry($config);
        return $expiry !== null && $expiry <= new \DateTimeImmutable();
    }

    /**
     * Used for metadata which has not been read from the DB, e.g. after an update with an expiry in the past.
     * Data read from the DB has already been filtered by notExpiredCondition().
     */
    protected function hasExpired(array $data): bool
    {
        if (isset($data['expiry'])
            && !empty($data['expiry'])
            && strtotime($data['expiry']) !== false
            && strtotime($data['expiry']) <= time()
        ) {
            return true;
        }

        return false;
    }

    /**
     * @return array|false
     */
    protected function getFileMetadataValue(string $path, string $property)
    {
        $meta = $this->getMetadata($path);
        if ($meta['type'] !== self::TYPE_FILE || !isset($meta[$property])) {
            return false;
        }
        return [
            $property => $meta[$property],
        ];
    }

    /**
     * @throws \InvalidArgumentException if the expiry is not a \DateTimeImmutable
     */
    private function getConfigExpiry(Config $config): ?\DateTimeImmutable
    {
        if (!$config->has('expiry')) {
            return null;
        }

        $expiry = $config->get('expiry');
        if (!($expiry instanceof \DateTimeImmutable)) {
            throw new \InvalidArgumentException(sprintf(
                'phlib/flysystem-pdo: Expiry must be an instance of \\DateTimeImmutable; %s given',
                get_debug_type($expiry),
            ));
        }

        return $expiry;
    }

    /**
     * @param string $type self::TYPE_FILE or self::TYPE_DIR
     * @param string|null $visibility 'public' or 'private'
     */
    protected function insertPath(
        string $type,
        string $path,
        ?string $visibility = null,
        ?string $mimeType = null,
        ?int $size = null,
        bool $enableCompression = true,
        ?\DateTimeImmutable $expiry = null,
        ?array $additional = null,
    ): int {
        $data = [
            'type' => $type === self::TYPE_DIRECTORY ? self::TYPE_DIRECTORY : self::TYPE_FILE,
            'path' => $path,
            'visibility' => $visibility,
            'mimetype' => $mimeType,
            'size' => $size,
            'is_compressed' => (int) $enableCompression,
        ];
        if ($expiry !== null) {
            $data['expiry'] = $expiry->format('Y-m-d H:i:s');
        }
        if ($additional !== null) {
            $data['meta'] = json_encode($additional);
        }

        $keys = array_keys($data);
        $fields = implode(', ', $keys);
        $values = implode(', ', array_map(function ($field): string {
            return ':' . $field;
        }, $keys));

        $insert = "INSERT INTO {$this->pathTable} ({$fields}) VALUES ({$values})";
        $stmt = $this->db->prepare($insert);
        $stmt->execute($data);

        return (int) $this->db->lastInsertId();
    }

    /**
     * @return int Number of expired files deleted
     */
    public function deleteExpired(\DateTimeImmutable $now = new \DateTimeImmutable()): int
    {
        $select = "SELECT path_id FROM {$this->pathTable} WHERE expiry <= :now";
        $stmt = $this->db->prepare($select);
        $stmt->execute([
            'now' => $now->format('Y-m-d H:i:s'),
        ]);

        $rows = $stmt->fetchAll(\PDO::FETCH_ASSOC);
        foreach ($rows as $row) {
            $this->deletePath((int) $row['path_id']);
            $this->deleteChunks((int) $row['path_id']);
        }

        return count($rows);
    }

    /**
     * SQL condition to match all paths below a directory; requires the params from getDescendantConditionBindParams().
     * A range is used rather than `LIKE`, as `LIKE` is case-insensitive in SQLite, and the range can use the path index.
     */
    private function descendantCondition(): string
    {
        return '(path >= :descendant_from AND path < :descendant_to)';
    }

    /**
     * With binary ordering of paths, everything starting with 'dir/' sorts from 'dir/' up to (but excluding) 'dir0',
     * as '0' is the character following '/'
     */
    private function getDescendantConditionBindParams(string $directory): array
    {
        $directory = rtrim($directory, '/');
        return [
            'descendant_from' => $directory . '/',
            'descendant_to' => $directory . '0',
        ];
    }

    /**
     * An expired file remains in the DB until it is purged by deleteExpired(), so it must be deleted before another
     * file can be stored at its path, to avoid a conflict with the unique index on the path
     */
    private function deleteExpiredPath(string $path): void
    {
        $select = "SELECT path_id FROM {$this->pathTable} WHERE path = :path AND expiry <= :now";
        $stmt = $this->db->prepare($select);
        $stmt->execute([
            'path' => $path,
            ...$this->getExpiredConditionBindParams(),
        ]);
        $data = $stmt->fetch(\PDO::FETCH_ASSOC);
        // Close the cursor, as further queries cannot run while an unbuffered MySQL result is still open
        $stmt->closeCursor();

        if (is_array($data)) {
            $this->deletePath((int) $data['path_id']);
            $this->deleteChunks((int) $data['path_id']);
        }
    }

    protected function deletePath(int $pathId): void
    {
        $delete = "DELETE FROM {$this->pathTable} WHERE path_id = :path_id";
        $stmt = $this->db->prepare($delete);
        $stmt->execute([
            'path_id' => $pathId,
        ]);
    }

    /**
     * @param resource $resource
     */
    protected function insertChunks(int $pathId, $resource, bool $enableCompression): void
    {
        rewind($resource);

        $compressFilter = null;
        if ($enableCompression) {
            $compressFilter = stream_filter_append($resource, 'zlib.deflate', STREAM_FILTER_READ);
        }

        $insert = "INSERT INTO {$this->chunkTable} (path_id, chunk_no, content) VALUES";
        $insert .= ' (:path_id, :chunk_no, :content)';

        $stmt = $this->db->prepare($insert);
        $chunk = 0;
        $chunkSize = $this->config->get('chunk_size');
        while (!feof($resource)) {
            $content = stream_get_contents($resource, $chunkSize);
            // when an empty stream is compressed it produces \000
            if ($content === '' || bin2hex($content) === '0300') {
                continue;
            }
            $stmt->execute([
                'path_id' => $pathId,
                'chunk_no' => $chunk++,
                'content' => $content,
            ]);
        }

        if (is_resource($compressFilter)) {
            stream_filter_remove($compressFilter);
        }
    }

    protected function deleteChunks(int $pathId): void
    {
        $delete = "DELETE FROM {$this->chunkTable} WHERE path_id = :path_id";
        $stmt = $this->db->prepare($delete);
        $stmt->execute([
            'path_id' => $pathId,
        ]);
    }

    protected function getTempFilename(): string
    {
        $tempDir = $this->config->get('temp_dir');
        return tempnam($tempDir, 'flysystempdo');
    }

    /**
     * @param string|resource $content
     * @return resource
     */
    protected function getTempResource(string $filename, $content)
    {
        $resource = fopen($filename, 'w+b');
        if (!is_resource($content)) {
            fwrite($resource, (string) $content);
        } else {
            while (!feof($content)) {
                fwrite($resource, stream_get_contents($content, 1024), 1024);
            }
        }
        rewind($resource);

        return $resource;
    }

    /**
     * @param resource $resource
     */
    protected function cleanupTemp($resource, string $filename): void
    {
        if (is_resource($resource)) {
            fclose($resource);
        }
        if (is_file($filename)) {
            unlink($filename);
        }
    }
}
