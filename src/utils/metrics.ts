export class MetricsCollector {
  private readonly startedAt = Date.now();
  private totalUploads = 0;
  private completedUploads = 0;
  private failedUploads = 0;
  private totalRowsProcessed = 0;
  private totalRowsInserted = 0;
  private totalRowsDuplicate = 0;
  private totalRowsFailed = 0;
  private shardInserts: Record<number, number> = {};

  recordUploadStarted() {
    this.totalUploads += 1;
  }

  recordUploadCompleted(stats: {
    totalRows: number;
    insertedRows: number;
    duplicateRows: number;
    failedRows: number;
    shardDistribution: Record<number, number>;
  }) {
    this.completedUploads += 1;
    this.totalRowsProcessed += stats.totalRows;
    this.totalRowsInserted += stats.insertedRows;
    this.totalRowsDuplicate += stats.duplicateRows;
    this.totalRowsFailed += stats.failedRows;

    for (const [shardIdStr, count] of Object.entries(stats.shardDistribution)) {
      const shardId = Number(shardIdStr);
      this.shardInserts[shardId] = (this.shardInserts[shardId] ?? 0) + count;
    }
  }

  recordUploadFailed() {
    this.failedUploads += 1;
  }

  snapshot() {
    const memory = process.memoryUsage();
    return {
      uptimeSeconds: Math.floor((Date.now() - this.startedAt) / 1000),
      uploads: {
        total: this.totalUploads,
        completed: this.completedUploads,
        failed: this.failedUploads,
      },
      records: {
        processed: this.totalRowsProcessed,
        inserted: this.totalRowsInserted,
        duplicatesSkipped: this.totalRowsDuplicate,
        failedValidation: this.totalRowsFailed,
      },
      shardInserts: this.shardInserts,
      memoryBytes: {
        rss: memory.rss,
        heapUsed: memory.heapUsed,
        heapTotal: memory.heapTotal,
      },
    };
  }
}

