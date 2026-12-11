import { randomUUID } from 'node:crypto';

let nextDatabase = 0;

export function freshDatabase() {
  return process.env.RTDB_ACCEPTANCE_ISOLATION === '1'
    ? `rtdb_case_${++nextDatabase}`
    : randomUUID();
}
