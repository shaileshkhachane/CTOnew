import { OLAPQuery, QueryResult } from '../olap/types.js';
import crypto from 'crypto';

export interface CacheEntry {
  key: string;
  query: OLAPQuery;
  result: QueryResult;
  timestamp: Date;
  hitCount: number;
  ttl: number; // Time to live in seconds
}

export interface CacheStats {
  totalQueries: number;
  cacheHits: number;
  cacheMisses: number;
  hitRate: number;
  entries: number;
  memoryUsage: number;
}

export class QueryCache {
  private cache: Map<string, CacheEntry> = new Map();
  private stats = {
    totalQueries: 0,
    cacheHits: 0,
    cacheMisses: 0,
  };
  private defaultTTL = 300; // 5 minutes
  private maxEntries = 1000;

  constructor(options?: { defaultTTL?: number; maxEntries?: number }) {
    if (options?.defaultTTL) this.defaultTTL = options.defaultTTL;
    if (options?.maxEntries) this.maxEntries = options.maxEntries;
  }

  get(query: OLAPQuery): QueryResult | null {
    this.stats.totalQueries++;
    const key = this.generateKey(query);
    const entry = this.cache.get(key);

    if (!entry) {
      this.stats.cacheMisses++;
      return null;
    }

    // Check if entry is expired
    const now = Date.now();
    const age = (now - entry.timestamp.getTime()) / 1000;
    if (age > entry.ttl) {
      this.cache.delete(key);
      this.stats.cacheMisses++;
      return null;
    }

    // Update hit count
    entry.hitCount++;
    this.stats.cacheHits++;
    
    console.log(`[QueryCache] Cache hit for query: ${key.substring(0, 32)}...`);
    return { ...entry.result, cached: true };
  }

  set(query: OLAPQuery, result: QueryResult, ttl?: number): void {
    const key = this.generateKey(query);
    
    // Evict entries if cache is full
    if (this.cache.size >= this.maxEntries) {
      this.evictLRU();
    }

    const entry: CacheEntry = {
      key,
      query,
      result,
      timestamp: new Date(),
      hitCount: 0,
      ttl: ttl || this.defaultTTL,
    };

    this.cache.set(key, entry);
    console.log(`[QueryCache] Cached query result: ${key.substring(0, 32)}...`);
  }

  invalidate(cubeName?: string): void {
    if (!cubeName) {
      this.cache.clear();
      console.log(`[QueryCache] Cleared all cache entries`);
      return;
    }

    let removed = 0;
    for (const [key, entry] of this.cache.entries()) {
      if (entry.query.cube === cubeName) {
        this.cache.delete(key);
        removed++;
      }
    }
    console.log(`[QueryCache] Invalidated ${removed} entries for cube: ${cubeName}`);
  }

  private evictLRU(): void {
    // Find least recently used entry (lowest hit count and oldest timestamp)
    let lruKey: string | null = null;
    let lruScore = Infinity;

    for (const [key, entry] of this.cache.entries()) {
      const age = Date.now() - entry.timestamp.getTime();
      const score = entry.hitCount * 1000 - age; // Favor recent and frequently accessed
      if (score < lruScore) {
        lruScore = score;
        lruKey = key;
      }
    }

    if (lruKey) {
      this.cache.delete(lruKey);
      console.log(`[QueryCache] Evicted LRU entry: ${lruKey.substring(0, 32)}...`);
    }
  }

  private generateKey(query: OLAPQuery): string {
    // Create a deterministic key from the query
    const normalized = {
      cube: query.cube,
      dimensions: [...query.dimensions].sort(),
      measures: [...query.measures].sort(),
      filters: query.filters ? [...query.filters].sort((a, b) => a.field.localeCompare(b.field)) : [],
      orderBy: query.orderBy || [],
      limit: query.limit,
      offset: query.offset,
      timeRange: query.timeRange,
    };

    const str = JSON.stringify(normalized);
    return crypto.createHash('sha256').update(str).digest('hex');
  }

  getStats(): CacheStats {
    const hitRate = this.stats.totalQueries > 0 
      ? (this.stats.cacheHits / this.stats.totalQueries) * 100 
      : 0;

    // Estimate memory usage
    let memoryUsage = 0;
    for (const entry of this.cache.values()) {
      memoryUsage += JSON.stringify(entry).length;
    }

    return {
      totalQueries: this.stats.totalQueries,
      cacheHits: this.stats.cacheHits,
      cacheMisses: this.stats.cacheMisses,
      hitRate: Math.round(hitRate * 100) / 100,
      entries: this.cache.size,
      memoryUsage,
    };
  }

  clear(): void {
    this.cache.clear();
    this.stats = {
      totalQueries: 0,
      cacheHits: 0,
      cacheMisses: 0,
    };
    console.log(`[QueryCache] Cache cleared`);
  }

  getTopQueries(limit = 10): CacheEntry[] {
    const entries = Array.from(this.cache.values());
    return entries
      .sort((a, b) => b.hitCount - a.hitCount)
      .slice(0, limit);
  }
}
