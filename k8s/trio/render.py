"""Render the three-node manifests from the shared k8s/ files and the trio Live files."""
from pathlib import Path
import sys
import yaml

root = Path(__file__).resolve().parents[1]


def read(name):
    return list(yaml.safe_load_all((root / name).read_text()))


def resources(mode):
    for obj in manifests(mode):
        if obj["kind"] == "Deployment":
            obj["spec"]["template"]["spec"]["enableServiceLinks"] = False
            obj["spec"]["minReadySeconds"] = 6
        yield obj


def manifests(mode):
    if mode == 'kafka':
        pool, kafka, *topics = read('kafka.yaml')
        pool['spec']['jvmOptions'] = {'-Xms': '256m', '-Xmx': '320m'}
        pool['spec']['resources']['requests']['memory'] = '512Mi'
        pool['spec']['resources']['limits']['memory'] = '768Mi'
        selector = {'matchExpressions': [{'key': 'kubernetes.io/hostname',
            'operator': 'In', 'values': ['k3d-openaq-trio-agent-1']}]}
        kafka['spec']['entityOperator']['template'] = {'pod': {'affinity': {
            'nodeAffinity': {'requiredDuringSchedulingIgnoredDuringExecution': {
                'nodeSelectorTerms': [selector]}}}}}
        yield pool
        yield kafka
        yield from topics
        for name in ['live-in', 'live-valid', 'live-dlq']:
            topic = read('kafka.yaml')[2]
            topic['metadata']['name'] = name
            yield topic
    elif mode == 'load':
        yield from read('validator.yaml')
        locust, svc = read('locust.yaml')
        locust['spec']['template']['spec']['nodeSelector'] = {
            'kubernetes.io/hostname': 'k3d-openaq-trio-agent-0'}
        yield locust
        yield svc
    elif mode == 'mongo':
        for obj in read('trio/mongo.yaml'):
            if obj['metadata']['name'] in ('mongo', 'mongo-data'):
                if obj['kind'] == 'Deployment':
                    obj['spec']['template']['spec']['nodeSelector'] = {
                        'kubernetes.io/hostname': 'k3d-openaq-trio-agent-1'}
                yield obj
    elif mode == 'live':
        validator = read('validator.yaml')[0]
        validator['metadata'].update(name='live-validator', labels={'app': 'live-validator'})
        spec = validator['spec']
        spec['selector']['matchLabels']['app'] = 'live-validator'
        spec['template']['metadata']['labels']['app'] = 'live-validator'
        pod = spec['template']['spec']
        del pod['topologySpreadConstraints']
        pod['nodeSelector'] = {'kubernetes.io/hostname': 'k3d-openaq-trio-agent-1'}
        container = pod['containers'][0]
        container['command'] = [arg.replace('autoscale-', 'live-') for arg in container['command']]
        container['command'] += ['--group', 'live-validator']
        yield validator
        pvc, config, consumer = read('trio/consumer.yaml')
        pod = consumer['spec']['template']['spec']
        pod['nodeSelector'] = {'kubernetes.io/hostname': 'k3d-openaq-trio-agent-0'}
        pod['containers'][0]['args'] = ['--master', 'local[1]', '--driver-memory', '512m',
            '--conf', 'spark.ui.enabled=false', '--conf', 'spark.sql.shuffle.partitions=3',
            'src/streaming/consumer.py']
        pod['containers'][0]['resources']['requests']['memory'] = '768Mi'
        pod['containers'][0]['resources']['limits']['memory'] = '1100Mi'
        yield from (pvc, config, consumer)
    else:
        raise ValueError(mode)


if __name__ == '__main__':
    yaml.safe_dump_all(resources(sys.argv[1]), sys.stdout, sort_keys=False)
