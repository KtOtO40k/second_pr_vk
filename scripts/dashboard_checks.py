"""Проверка фактических запросов всех пяти панелей Grafana."""
import base64
from datetime import timedelta
import json


def check_panels(http, run_id, anchor, expected_count, expected_windows):
    auth = {'Authorization': 'Basic ' + base64.b64encode(b'admin:lab-admin').decode()}
    dashboard = http('http://localhost:3000/api/dashboards/uid/iot-live', headers=auth)['dashboard']
    result = {}
    for panel in dashboard['panels']:
        targets = []
        for target in panel['targets']:
            t = dict(target)
            t['datasource'] = panel['datasource']
            t['rawSql'] = t['rawSql'].replace('${run:sqlstring}', "'" + run_id.replace("'", "''") + "'")
            targets.append(t)
        body = {'from': str(int(anchor.timestamp()*1000)),
                'to': str(int((anchor+timedelta(minutes=20)).timestamp()*1000)),
                'queries': targets}
        data = http('http://localhost:3000/api/ds/query', json.dumps(body).encode(),
                    dict(auth, **{'Content-Type': 'application/json'}))
        answer = data['results']['A']
        assert not answer.get('error'), (panel['id'], answer)
        frames = answer.get('frames', [])
        assert frames and any(f.get('data', {}).get('values') and f['data']['values'][0] for f in frames), (panel['id'], answer)
        if panel['id'] == 3:
            assert frames[0]['data']['values'][0][0] > 0, answer
        if panel['id'] == 4:
            assert frames[0]['data']['values'][0][0] == expected_count, answer
        if panel['id'] == 5:
            assert sum(len(f['data']['values'][0]) for f in frames) == expected_windows, answer
        result[str(panel['id'])] = {'title': panel['title'], 'passed': True, 'response': data}
    assert len(result) == 5, result
    return result
