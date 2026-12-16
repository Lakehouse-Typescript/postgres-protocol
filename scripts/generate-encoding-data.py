"""Generate wire conversion tables from a UTF8 PostgreSQL database using psql."""

import argparse
import base64
import json
import subprocess
import zlib

ENCODINGS = [
    'EUC_JP', 'EUC_CN', 'EUC_KR', 'EUC_TW', 'EUC_JIS_2004',
    *[f'LATIN{i}' for i in range(1, 11)],
    *[f'WIN{i}' for i in (866, 874, 1250, 1251, 1252, 1253, 1254, 1255, 1256, 1257, 1258)],
    *[f'ISO_8859_{i}' for i in (5, 6, 7, 8)],
    'KOI8R', 'KOI8U', 'SJIS', 'BIG5', 'GBK', 'UHC', 'GB18030', 'JOHAB', 'SHIFT_JIS_2004',
]

def hex_byte(n):
    return f"lpad(to_hex({n}), 2, '0')"

def series(last):
    return f'generate_series(0, {last})'

def candidates(enc):
    queries = [f"select {hex_byte('n')} h from generate_series(128,255) n"]
    if enc in ('EUC_JP', 'EUC_CN', 'EUC_KR', 'EUC_TW', 'EUC_JIS_2004'):
        queries.append(f"select {hex_byte('a')} || {hex_byte('b')} h from (select 142 a union all select generate_series(161,254)) x cross join generate_series(161,254) b")
        if enc in ('EUC_JP', 'EUC_JIS_2004'):
            queries.append(f"select '8f' || {hex_byte('a')} || {hex_byte('b')} h from generate_series(161,254) a cross join generate_series(161,254) b")
        if enc == 'EUC_TW':
            queries.append(f"select '8e' || {hex_byte('a')} || {hex_byte('b')} || {hex_byte('c')} h from generate_series(161,176) a cross join generate_series(161,254) b cross join generate_series(161,254) c")
    elif enc in ('SJIS', 'SHIFT_JIS_2004'):
        queries.append(f"select {hex_byte('a')} || {hex_byte('b')} h from (select generate_series(129,159) a union all select generate_series(224,252)) x cross join generate_series(64,252) b")
    elif enc in ('BIG5', 'GBK', 'UHC', 'GB18030', 'JOHAB'):
        queries.append(f"select {hex_byte('a')} || {hex_byte('b')} h from generate_series(129,254) a cross join generate_series(64,254) b")
        if enc == 'GB18030':
            queries.append(f"""select {hex_byte('129 + n / 12600')} ||
              {hex_byte('48 + (n / 1260) % 10')} ||
              {hex_byte('129 + (n / 10) % 126')} ||
              {hex_byte('48 + n % 10')} h from {series(1587599)} n""")
    return ' union all '.join(queries)

def pointer(h):
    a, b, c, d = bytes.fromhex(h)
    return (((a - 129) * 10 + b - 48) * 126 + c - 129) * 10 + d - 48

def add_range(ranges, key, value):
    if ranges and ranges[-1][1] + 1 == key and ranges[-1][2] + key - ranges[-1][0] == value:
        ranges[-1][1] = key
    else:
        ranges.append([key, key, value])

def main():
    p = argparse.ArgumentParser()
    p.add_argument('--database', default='postgres')
    p.add_argument('--output', required=True)
    args = p.parse_args()
    sql = ["""
create function pg_temp.try_encode(t text, enc name) returns bytea language plpgsql as $$
begin return convert_to(t, enc);
exception when untranslatable_character or character_not_in_repertoire then return null;
end $$;
create function pg_temp.try_decode(b bytea, enc name) returns text language plpgsql as $$
begin return convert_from(b, enc);
exception when untranslatable_character or character_not_in_repertoire then return null;
end $$;
"""]
    for enc in ENCODINGS:
        sql.append(f"\\echo ENC:{enc}\n")
        sql.append(f"""select 'E|' || i || '|' || encode(b,'hex')
from generate_series(128,1114111) i
cross join lateral (select pg_temp.try_encode(chr(i), '{enc}') b offset 0) t
where i not between 55296 and 57343 and b is not null order by i;
""")
        sql.append(f"""select 'D|' || h || '|' || encode(convert_to(t,'UTF8'),'hex') ||
  case when char_length(t) > 1 then '|' || encode(pg_temp.try_encode(t, '{enc}'),'hex') else '' end
from ({candidates(enc)}) s
cross join lateral (select pg_temp.try_decode(decode(h,'hex'), '{enc}') t offset 0) x
where t is not null {"order by h" if enc == 'GB18030' else ''};
""")
    proc = subprocess.Popen(['psql', '-XqAt', '-v', 'ON_ERROR_STOP=1', '-d', args.database],
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    # Write SQL without blocking on the output pipe.
    import threading
    def feed():
        try:
            proc.stdin.write(''.join(sql))
        finally:
            proc.stdin.close()
    thread = threading.Thread(target=feed)
    thread.start()
    data = {}
    current = None
    for line in proc.stdout:
        line = line.rstrip('\n')
        if line.startswith('ENC:'):
            current = line[4:]
            data[current] = {'e': [], 'd': [], 'c': [], 'er': [], 'dr': []}
            print('Generating ' + current, flush=True)
            continue
        fields = line.split('|')
        if not current or fields[0] not in ('E', 'D'):
            raise ValueError('Unexpected output: ' + line[:100])
        entry = data[current]
        if fields[0] == 'E':
            cp, h = int(fields[1]), fields[2]
            if current == 'GB18030' and len(h) == 8:
                add_range(entry['er'], cp, pointer(h))
            else:
                entry['e'].append([cp, h])
        else:
            h, utf = fields[1:3]
            s = bytes.fromhex(utf).decode('utf8')
            if current == 'GB18030' and len(h) == 8 and len(s) == 1:
                add_range(entry['dr'], pointer(h), ord(s))
            else:
                entry['d'].append([h, s])
            if len(fields) > 3 and fields[3]:
                entry['c'].append([s, fields[3]])
    thread.join()
    if proc.wait() != 0:
        raise SystemExit('PostgreSQL conversion generation failed')
    out = ['// Generated by scripts/generate-encoding-data.py using PostgreSQL conversions.\n',
           '// See docs/postgresql-license.txt for conversion data notices.\n',
           'export const postgresEncodingData: Readonly<Record<string, string>> = {\n']
    for enc, entry in data.items():
        raw = json.dumps(entry, ensure_ascii=True, separators=(',', ':')).encode()
        compressed = base64.b64encode(zlib.compress(raw, 9)).decode()
        out.append(f"  {enc}: '{compressed}',\n")
    out.append('};\n')
    with open(args.output, 'w') as f:
        f.write(''.join(out))

if __name__ == '__main__':
    main()
