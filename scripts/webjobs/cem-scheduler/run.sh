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
exec sh "$APP_PATH/scripts/run/scheduler.sh"
