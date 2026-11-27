"""Контролируемая интеграционная проверка. Python 3.10+, только стандартная библиотека.

python scripts/verify.py
Требует работающий Docker. Ничего не удаляет; каждый запуск изолирован run_id.
"""
import argparse
import base64
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
import os
import re
from pathlib import Path
import subprocess
import time
import urllib.request
import uuid

if __package__:
    from .dashboard_checks import check_panels
else:
    from dashboard_checks import check_panels

ROOT = Path(__file__).resolve().parents[1]
DC = ['docker', 'compose']

def command(args, timeout=600):
    p = subprocess.run(args, cwd=ROOT, capture_output=True, text=True,
                       encoding='utf-8', errors='replace', timeout=timeout)
    if p.returncode:
        raise RuntimeError(f'{args[:6]} exited {p.returncode}:\n{p.stdout}\n{p.stderr}')
    return p.stdout

def http(url, data=None, headers=None):
    req = urllib.request.Request(url, data=data, headers=headers or {})
    with urllib.request.urlopen(req, timeout=30) as response:
        return json.load(response)

def trino(sql):
    page = http('http://localhost:' + os.environ.get('TRINO_HTTP_PORT', '18080') + '/v1/statement', sql.encode(),
                {'X-Trino-User': 'lab', 'Content-Type': 'text/plain'})
    rows = []
    deadline = time.monotonic() + 120
    while True:
        if time.monotonic() > deadline:
            raise TimeoutError("Trino query exceeded 120 seconds")
        if 'error' in page:
            raise RuntimeError(json.dumps(page['error'], ensure_ascii=False))
        rows.extend(page.get('data', []))
        if not page.get('nextUri'):
            return rows
        time.sleep(0.1)
        page = http(page['nextUri'])

def wait_for(label, fn, timeout=240):
    print(label, flush=True)
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            value = fn()
            if value:
                return value
        except Exception as exc:
            last = str(exc)
        time.sleep(3)
    raise TimeoutError(f'{label}: {last}')

def progress():
    return json.loads(command(DC + ['exec', '-T', 'spark-stream', 'cat', '/checkpoints/' + os.environ.get('PIPELINE_ID','v2') + '/status.json'], 30))

def sql_literal(s):
    return "'" + s.replace("'", "''") + "'"

def parse_timestamp(value):
    # Trino returns "2026-11-27 06:28:00.000 UTC" for Iceberg timestamptz;
    # PostgreSQL serving timestamps are UTC without an explicit suffix.
    parsed = datetime.fromisoformat(value.replace(" UTC", "+00:00").replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--run-id', default='verify-' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S') + '-' + uuid.uuid4().hex[:6])
    args = ap.parse_args()
    run = args.run_id
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", run):
        ap.error("run-id must contain 1-100 letters, digits, underscores or hyphens")
    run_sql = sql_literal(run)
    pipeline = 'verify-' + uuid.uuid4().hex[:12]
    topic = 'iot.' + pipeline
    os.environ['PIPELINE_ID'] = pipeline
    os.environ['KAFKA_TOPIC'] = topic
    out = ROOT / 'docs' / 'verification' / run
    out.mkdir(parents=True, exist_ok=False)
    report_hash = hashlib.sha256((ROOT / 'отчет.md').read_bytes()).hexdigest()
    anchor = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(minutes=30)
    manifest = {'run_id':run,'anchor':anchor.isoformat(),'pipeline_id':pipeline,'topic':topic,'phases':[]}
    result = {'run_id':run,'passed':False,'report_sha256_before':report_hash}
    def save(name, value):
        (out / name).write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + '\n', encoding='utf-8')
    def ev(name, seconds, value, device='sensor-01', metric='temperature'):
        return {'run_id':run,'event_id':run + ':' + name,'device_id':device,'metric':metric,
                'value':float(value),'event_ts_ms':int((anchor + timedelta(seconds=seconds)).timestamp()*1000)}
    all_events = {}
    def send(label, events):
        print('Sending ' + label, flush=True)
        output = command(DC + ['--profile','test','run','--rm','-T','scenario-producer',json.dumps(events)])
        ack = json.loads(output.strip().splitlines()[-1])
        assert ack['delivered'] == len(events), ack
        manifest['phases'].append({'name':label,'events':events,'ack':ack})
        save('manifest.json',manifest)
        for event in events:
            all_events[event['event_id']] = event
        def consumed():
            snapshot = progress()
            for name in ('raw_ingest','live_metrics'):
                q = snapshot[name]
                if not q['active'] or q['exception']:
                    raise RuntimeError(q)
                p = q['progress']
                if not p or not p.get('sources'):
                    return False
                end = p['sources'][0]['endOffset']
                if isinstance(end,str):
                    end = json.loads(end)
                for partition, offset in ack['end_offsets'].items():
                    if end.get(topic,{}).get(partition,0) < offset:
                        return False
            return snapshot
        snap = wait_for('Waiting for both queries to commit phase ' + label, consumed)
        save('progress-' + label + '.json',snap)
    def raw_rows():
        return trino('SELECT event_id, device_id, metric, value, event_time FROM lake.iot.events WHERE run_id=' + run_sql)
    def live_rows():
        return trino('SELECT window_start, device_id, cnt, avg_value, max_value, event_ids FROM lake.iot.live_metrics WHERE run_id=' + run_sql + " AND device_id <> '__control__' ORDER BY 1,2")
    def live_ids():
        return {event_id for row in live_rows() for event_id in row[5]}
    def expected_groups(events):
        groups = {}
        for event in events:
            dt = datetime.fromtimestamp(event['event_ts_ms']/1000,timezone.utc).replace(second=0,microsecond=0)
            groups.setdefault((dt,event['device_id']),[]).append(event)
        return groups
    def check_groups(rows, expected):
        groups = expected_groups(expected)
        assert len(rows) == len(groups), (rows, groups)
        for row in rows:
            key = (parse_timestamp(row[0]),row[1])
            events = groups[key]
            values = [e['value'] for e in events]
            assert row[2] == len(events), row
            assert math.isclose(row[3],sum(values)/len(values),abs_tol=1e-8), row
            assert math.isclose(row[4],max(values),abs_tol=1e-8), row
            assert set(row[5]) == {e['event_id'] for e in events}, row
    try:
        command(DC + ['up','-d','redpanda-init','minio','postgres','spark-stream','trino','grafana'], timeout=2400)
        wait_for('Waiting for Spark queries', lambda: all(q['active'] and q['progress'] for q in progress().values()),900)
        wait_for('Waiting for shared catalog in Trino',lambda: trino('SELECT count(*) FROM lake.iot.events'),300)
        a,b,c,d,e,late,f = (ev('a',10,20),ev('b',40,24),ev('c',70,30,'sensor-02'),
                          ev('d-ooo',20,22),ev('e',180,32,'sensor-02'),ev('late',30,100),ev('f-after-restart',500,26))
        send('initial',[a,b,a,c])
        send('within-watermark',[d,e])
        expected_live = [a,b,c,d,e]
        # Допустимо поздний d пришёл ПОСЛЕ c, но до закрытия первого окна.
        wait_for('Waiting for first window to close',lambda: {a['event_id'],b['event_id'],d['event_id']} <= live_ids())
        send('too-late',[late,a])
        send('close-windows',[ev('control-1',480,0,'__control__','control')])
        expected_ids = {v['event_id'] for v in expected_live}
        wait_for('Waiting for exact live IDs',lambda: live_ids() == expected_ids)
        first_rows = live_rows()
        check_groups(first_rows,expected_live)
        before_restart = progress()
        old_query_run = before_restart['live_metrics']['run_id']
        command(DC + ['restart','spark-stream'])
        wait_for('Waiting for checkpoint recovery',lambda: progress()['live_metrics'].get('run_id') and progress()['live_metrics']['run_id'] != old_query_run,600)
        after_restart = progress()
        for name in ('raw_ingest', 'live_metrics'):
            assert before_restart[name]['query_id'] == after_restart[name]['query_id'], 'Checkpoint query ID changed'
            assert before_restart[name]['run_id'] != after_restart[name]['run_id'], 'Query did not restart'
        save('checkpoint-identities.json', {'before':before_restart, 'after':after_restart})
        send('replay-after-restart',[a,b,c,d,e,late])
        assert live_rows() == first_rows, 'Replay changed closed live windows'
        send('new-after-restart',[f])
        send('close-after-restart',[ev('control-2',900,0,'__control__','control')])
        expected_live.append(f)
        expected_ids.add(f['event_id'])
        wait_for('Waiting for new window after recovery',lambda: live_ids() == expected_ids)
        final_rows = live_rows()
        check_groups(final_rows,expected_live)
        raw = raw_rows()
        assert len(raw) == len(all_events), (len(raw),len(all_events))
        assert {r[0] for r in raw} == set(all_events), 'Missing/extra raw IDs'
        for row in raw:
            source = all_events[row[0]]
            assert row[1:4] == [source['device_id'],source['metric'],source['value']], row
            assert parse_timestamp(row[4]).timestamp()*1000 == source['event_ts_ms'], row
        delta = {row[0] for row in raw if row[2]=='temperature'} - live_ids()
        assert delta == {late['event_id']}, delta
        # Сравнение строго по тем же ключам (минута, датчик), включая полностью отсутствующие окна.
        comparison = trino("""WITH raw AS (
          SELECT date_trunc('minute', event_time) w, device_id, count(*) cnt
          FROM lake.iot.events WHERE run_id=""" + run_sql + """ AND metric='temperature' GROUP BY 1,2
        ), live AS (
          SELECT window_start w,device_id,cnt FROM lake.iot.live_metrics
          WHERE run_id=""" + run_sql + """ AND device_id <> '__control__'
        ) SELECT coalesce(r.w,l.w),coalesce(r.device_id,l.device_id),coalesce(r.cnt,0),coalesce(l.cnt,0),
          coalesce(r.cnt,0)-coalesce(l.cnt,0) FROM raw r FULL JOIN live l ON r.w=l.w AND r.device_id=l.device_id ORDER BY 1,2""")
        assert sum(r[4] for r in comparison)==1, comparison
        batch_output = command(DC + ['--profile','batch','run','--rm','-T','spark-batch'])
        (out/'batch.log').write_text(batch_output,encoding='utf-8')
        daily = trino('SELECT day,device_id,cnt,avg_value,min_value,max_value FROM lake.iot.daily_report WHERE run_id=' + run_sql + ' ORDER BY 1,2')
        daily_groups = {}
        for v in all_events.values():
            if v['metric']=='temperature':
                key=(datetime.fromtimestamp(v['event_ts_ms']/1000,timezone.utc).date().isoformat(),v['device_id'])
                daily_groups.setdefault(key,[]).append(v['value'])
        assert len(daily)==len(daily_groups)
        for row in daily:
            values = daily_groups[(row[0],row[1])]
            assert row[2]==len(values) and math.isclose(row[3],round(sum(values)/len(values),3),abs_tol=1e-8)
            assert row[4:]==[min(values),max(values)]
        pg_sql = 'SELECT json_agg(t) FROM (SELECT window_start,device_id,cnt,avg_value,max_value FROM public.live_metrics WHERE run_id=' + run_sql + " AND device_id <> '__control__' ORDER BY 1,2) t"
        pg = json.loads(command(DC + ['exec','-T','postgres','psql','-U','iceberg','-d','iceberg_catalog','-Atc',pg_sql]))
        assert len(pg)==len(final_rows)
        for p,l in zip(pg,final_rows):
            assert parse_timestamp(p['window_start'])==parse_timestamp(l[0])
            assert [p['device_id'],p['cnt'],p['avg_value'],p['max_value']]==l[1:5]
        auth = {'Authorization':'Basic '+base64.b64encode(b'admin:lab-admin').decode()}
        dashboard = http('http://localhost:3000/api/dashboards/uid/iot-live',headers=auth)
        assert len(dashboard['dashboard']['panels'])==5
        health = http('http://localhost:3000/api/datasources/uid/iot-postgres/health',headers=auth)
        assert health['status']=='OK', health
        # Проверяем запросы панелей через Grafana, а не только наличие JSON дашборда.
        query = {'from':str(int(anchor.timestamp()*1000)), 'to':str(int((anchor+timedelta(minutes=20)).timestamp()*1000)),
                 'queries':[{'refId':'A','datasource':{'type':'grafana-postgresql-datasource','uid':'iot-postgres'},
                             'format':'table','rawSql':'SELECT window_start, device_id, cnt, avg_value FROM public.live_metrics WHERE run_id='+run_sql+" AND device_id <> '__control__' ORDER BY 1,2"}]}
        grafana_data = http('http://localhost:3000/api/ds/query', json.dumps(query).encode(),dict(auth,**{'Content-Type':'application/json'}))
        a_result = grafana_data['results']['A']
        assert not a_result.get('error'), a_result
        assert sum(len(frame['data']['values'][0]) for frame in a_result['frames'])==len(final_rows)
        panel_checks = check_panels(http, run, anchor, len(expected_ids), len(final_rows))
        save('grafana-panels.json', panel_checks)
        save('trino-raw.json',raw)
        save('trino-live.json',final_rows)
        save('trino-daily.json',daily)
        save('window-comparison.json',comparison)
        save('postgres-live.json',pg)
        save('grafana-query.json',grafana_data)
        save('grafana-health.json',health)
        (out/'docker-ps.txt').write_text(command(DC+['ps']),encoding='utf-8')
        source_messages=sum(len(p['events']) for p in manifest['phases'])
        result.update(passed=True,source_messages=source_messages,raw_unique=len(raw),
                      temperature_unique=sum(v['metric']=='temperature' for v in all_events.values()),
                      live_unique=len(expected_ids),late_event_ids=sorted(delta),
                      checkpoint_restart=True,postgres_matches_iceberg=True,trino_daily_matches_expected=True,
                      grafana_query_passed=True,grafana_all_panels_passed=True,checkpoint_query_ids_preserved=True,window_comparison=comparison,
                      report_sha256_after=hashlib.sha256((ROOT/'отчет.md').read_bytes()).hexdigest())
        assert result['report_sha256_after']==report_hash, 'Report was modified'
        print(json.dumps(result,ensure_ascii=False,indent=2))
    except Exception as exc:
        result['passed']=False
        result['error']=str(exc)
        try:
            (out/'spark-error.log').write_text(command(DC+['logs','--tail','160','spark-stream']),encoding='utf-8')
        except Exception:
            pass
        raise
    finally:
        save('result.json',result)
        print('Evidence: '+str(out),flush=True)

if __name__=='__main__':
    main()
