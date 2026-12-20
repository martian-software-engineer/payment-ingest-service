import type Redis from 'ioredis';
import {duplicatesSkipped} from "./metrics";

export class DedupeCache {
    constructor(
        private readonly redis : Redis,
        private readonly design: string,
        private readonly ttlSecond = 3600
    ) {}

    async knownDone(eventIds: string[]) : Promise<Set<string>> {
        if (eventIds.length === 0) return new Set();
        try {
            const values = await this.redis.mget(eventIds.map(id => `evt:${id}`));
            const done = new Set(eventIds.filter((_, i) => values[i] !== null));
            if (done.size) duplicatesSkipped.inc({ design: this.design, source: 'cache' }, done.size);
            return done;
        } catch {
            return new Set();
        }
    }

    async markDone(eventIds: string[]) : Promise<void> {
        if (eventIds.length === 0) return;
        try {
             const pipe = this.redis.pipeline();
             for (const id of eventIds) pipe.set(`evt:${id}`, '1', 'EX', this.ttlSecond);
             await pipe.exec();
        } catch  {
        }
    }
}