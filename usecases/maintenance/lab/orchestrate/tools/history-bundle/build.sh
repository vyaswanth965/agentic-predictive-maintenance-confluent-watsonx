#!/usr/bin/env bash
# Rebuilds maintenance.sqlite from the Postgres seed SQL so the bundle is
# reproducible without a live DB. Strips a few Postgres-isms from the SQL
# and feeds the result to sqlite3.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
SEED_DIR="${HERE}/../../../../../../instructor/maintenance/mcp/dbs/setup"
OUT="${HERE}/maintenance.sqlite"

command -v sqlite3 >/dev/null || { echo "sqlite3 required"; exit 1; }

rm -f "$OUT"

python3 - "$SEED_DIR/01_schema.sql" "$SEED_DIR/02_seed.sql" "$OUT" <<'PY'
import re, sqlite3, sys
schema_path, seed_path, out = sys.argv[1], sys.argv[2], sys.argv[3]

_idx_counter = [0]

def pg_to_sqlite(sql: str) -> str:
    sql = re.sub(r"\bTIMESTAMPTZ\b", "TEXT", sql, flags=re.I)
    # SERIAL / BIGSERIAL PRIMARY KEY → INTEGER PRIMARY KEY AUTOINCREMENT
    sql = re.sub(r"\b(BIG)?SERIAL\s+PRIMARY\s+KEY\b", "INTEGER PRIMARY KEY AUTOINCREMENT", sql, flags=re.I)
    # SERIAL / BIGSERIAL (standalone) → INTEGER
    sql = re.sub(r"\b(BIG)?SERIAL\b", "INTEGER", sql, flags=re.I)
    sql = re.sub(r"DEFAULT\s+NOW\(\)", "DEFAULT (datetime('now'))", sql, flags=re.I)
    sql = re.sub(r"DEFAULT\s+CURRENT_DATE", "DEFAULT (date('now'))", sql, flags=re.I)
    # Remove REFERENCES constraints (SQLite is lax about these for our purposes)
    sql = re.sub(r"\s+REFERENCES\s+\w+\([^)]+\)", "", sql, flags=re.I)
    # Postgres-only statements we don't need in a read-only SQLite snapshot:
    sql = re.sub(r"^\s*(CREATE\s+ROLE|GRANT|REVOKE|ALTER\s+DEFAULT\s+PRIVILEGES|CREATE\s+EXTENSION)[^;]*;", "",
                 sql, flags=re.I | re.M)
    # Remove partial index WHERE clauses (SQLite supports them but simpler to drop)
    sql = re.sub(r"(CREATE\s+INDEX[^;]*?)\s+WHERE\s+[^;]+;", r"\1;", sql, flags=re.I)
    # CREATE INDEX ON table (...) → CREATE INDEX idx_N ON table (...)
    def _fix_index(m):
        _idx_counter[0] += 1
        return f"CREATE INDEX idx_{_idx_counter[0]} ON"
    sql = re.sub(r"CREATE\s+INDEX\s+ON\b", _fix_index, sql, flags=re.I)

    # Handle compound time expressions: NOW() - INTERVAL 'X days' + INTERVAL 'Y hours/minutes'
    # Convert to datetime('now', '-X days', '+Y hours')
    def convert_compound_interval(m):
        base = m.group(0)
        # Extract all intervals
        intervals = re.findall(r"([+-])\s*INTERVAL\s*'(\d+)\s*(\w+)'", base, re.I)
        if not intervals:
            return base
        modifiers = []
        for sign, num, unit in intervals:
            # Normalize unit
            unit = unit.lower().rstrip('s')  # days -> day, hours -> hour
            if unit in ('day', 'hour', 'minute', 'second'):
                unit += 's'  # SQLite uses plural
            prefix = '+' if sign == '+' else '-'
            modifiers.append(f"'{prefix}{num} {unit}'")
        return f"datetime('now', {', '.join(modifiers)})"

    # Match NOW() followed by one or more INTERVAL expressions
    sql = re.sub(
        r"NOW\(\)\s*[-+]\s*INTERVAL\s*'\d+\s*\w+'(?:\s*[-+]\s*INTERVAL\s*'\d+\s*\w+')*",
        convert_compound_interval,
        sql,
        flags=re.I
    )

    # Simple single interval: CURRENT_DATE - INTERVAL 'N days'
    sql = re.sub(r"CURRENT_DATE\s*-\s*INTERVAL\s*'(\d+)\s*days?'",
                 r"date('now', '-\1 days')", sql, flags=re.I)

    return sql

conn = sqlite3.connect(out)
for p in (schema_path, seed_path):
    with open(p) as f:
        conn.executescript(pg_to_sqlite(f.read()))
conn.commit()
print(f"built {out}")
PY

echo "maintenance.sqlite ready:"
sqlite3 "$OUT" "SELECT 'machines=' || COUNT(*) FROM machines;
                SELECT 'incidents=' || COUNT(*) FROM incidents;
                SELECT 'maintenance_history=' || COUNT(*) FROM maintenance_history;
                SELECT 'parts_inventory=' || COUNT(*) FROM parts_inventory;"
