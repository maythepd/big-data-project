#!/usr/bin/env bash
source "$(dirname "$0")/env.sh"
date -Is
free -h
k get nodes
k get kafka,kafkatopic,pvc
k get pods -o wide
k get hpa
k top nodes
k top pods
