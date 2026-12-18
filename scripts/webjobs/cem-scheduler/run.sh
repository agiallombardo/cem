#!/bin/sh
# App Service continuous WebJob for the CEM scheduler. APP_PATH names the directory the deployed app is
# served from (with a build during deployment it is not /home/site/wwwroot).
set -eu
if [ -z "${APP_PATH:-}" ]; then
  echo "cem-scheduler: APP_PATH is not set, cannot find the deployed app" >&2
  exit 1
fi
# The app's packages: put its virtual environment first on PATH, if it is inside the app directory.
for venv in "$APP_PATH/antenv" "$APP_PATH/.venv"; do
  if [ -x "$venv/bin/python" ]; then
    PATH="$venv/bin:$PATH"
    export PATH
    break
  fi
done
# Not exec: to stop a WebJob, App Service creates the file $WEBJOBS_SHUTDOWN_FILE, waits stopping_wait_time
# (settings.job) and then kills it. CEM stops on SIGTERM, so this shell watches for the file and sends it.
# That kill may reach only this shell and leave CEM running, so it kills a CEM that is still there itself,
# CEM_WEBJOB_KILL_AFTER_S seconds after the stop: keep that under stopping_wait_time.
child=
stopping=
waited=0
term() { kill -TERM "$child" 2>/dev/null || true; }
stop() {
  if [ -z "$stopping" ]; then
    stopping=1
    if [ -n "$child" ]; then term; fi
  fi
}
trap stop TERM INT
sh "$APP_PATH/scripts/run/scheduler.sh" &
child=$!
if [ -n "$stopping" ]; then term; fi # the stop came while the child was being started
while kill -0 "$child" 2>/dev/null; do
  if [ -n "${WEBJOBS_SHUTDOWN_FILE:-}" ] && [ -e "$WEBJOBS_SHUTDOWN_FILE" ]; then
    stop
  fi
  if [ -n "$stopping" ]; then
    if [ "$waited" -ge "${CEM_WEBJOB_KILL_AFTER_S:-55}" ]; then
      kill -KILL "$child" 2>/dev/null || true
    fi
    waited=$((waited + 1))
  fi
  sleep 1 || true # a signal to the whole process group ends the sleep too
done
status=0
wait "$child" || status=$?
exit "$status"
