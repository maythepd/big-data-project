#!/usr/bin/env bash
source "$(dirname "$0")/env.sh"
apply() { python3 k8s/trio/render.py "$1" | k apply -f -; }
ready() { k rollout status "deployment/$1" --timeout=200s; }
case ${1:-} in
  kafka)
    apply kafka
    k wait kafka/openaq --for=condition=Ready --timeout=420s
        wait_brokers
    k wait kafkatopic --all --for=condition=Ready --timeout=180s
    ;;
  images)
    import_image openaq-app:dev "$server" "$worker" "k3d-$cluster-agent-1"
    import_image mongo:8.0.4 "k3d-$cluster-agent-1"
    import_image openaq-latest:3.5.9 "$worker"
    ;;
  live|load)
    k wait kafka/openaq --for=condition=Ready --timeout=90s
        wait_brokers
    k wait kafkatopic --all --for=condition=Ready --timeout=90s
    if [[ "$1" == live ]]; then
        if k get deploy locust >/dev/null 2>&1; then
            k scale deployment/locust --replicas=0
            k wait --for=delete pod -l app=locust --timeout=90s
            k annotate scaledobject validator autoscaling.keda.sh/paused-replicas=0 --overwrite
            k wait scaledobject/validator --for=condition=Paused --timeout=60s
            k scale deployment/validator --replicas=0
            k wait --for=delete pod -l app=validator --timeout=120s
        fi
        if [[ -z $(k get secret demo-mongo --ignore-not-found -o name) ]]; then
            openssl rand -hex 24 | tr -d '\n' | k create secret generic demo-mongo --from-file=password=/dev/stdin
        fi
        apply mongo
        k scale deploy/mongo --replicas=1
        ready mongo
        python3 k8s/trio/access.py --bootstrap
        apply live
        k scale deploy/live-validator deploy/consumer --replicas=1
        ready live-validator
        ready consumer
    else
        for app in consumer live-validator mongo; do
            if k get deploy "$app" >/dev/null 2>&1; then
                k scale deploy/"$app" --replicas=0
                k wait --for=delete pod -l app="$app" --timeout=120s
            fi
        done
        if k get scaledobject validator >/dev/null 2>&1; then
            k annotate scaledobject validator autoscaling.keda.sh/paused-replicas-
        fi
        apply load
        if [[ $(k get deploy validator -o jsonpath='{.spec.replicas}') == 0 ]]; then
            k scale deploy/validator --replicas=1
        fi
        k scale deployment/locust --replicas=1
        ready validator
        ready locust
        k wait scaledobject/validator --for=condition=Ready --timeout=120s
    fi
    ;;
  *) echo 'Expected kafka, images, live or load' >&2; exit 2 ;;
esac
k get pods,pvc -o wide
