#!/bin/bash
# Deploy the latest commit of the branch: git pull -> build image -> refresh .env -> restart -> /readyz.
# If /readyz does not become ok within 120 s, roll back to the previous commit and image automatically.
# Note: a restart resets the demo clock to SNAPSHOT_ANCHOR while the database keeps its bookings;
#       run reset-demo.sh afterwards for a clean demo.
# Usage (root): update.sh [--no-pull]
. "$(dirname "$0")/lib.sh"
need_root
cd "$SRC" || exit 1
BRANCH="$(cat "$SETUHAUL_HOME/BRANCH" 2>/dev/null || echo whatsapp-api)"
PREV_COMMIT="$(git rev-parse HEAD)"
PREV_TAG="$(cat "$SETUHAUL_HOME/APP_TAG" 2>/dev/null || true)"
[ "${1:-}" = "--no-pull" ] || git pull --ff-only origin "$BRANCH"
NEW_TAG="$(git rev-parse --short=12 HEAD)"

write_compose_env() {   # CHANNEL=sim turns on the "demo" profile (the sim container behind /demo/)
  local prof=""; [ "$(envval CHANNEL)" = sim ] && prof=demo
  printf 'APP_TAG=%s\nDOMAIN=%s\nSETUHAUL_HOME=%s\nCOMPOSE_PROFILES=%s\n' "$1" "$(envval DOMAIN)" "$SETUHAUL_HOME" "$prof" > "$SETUHAUL_HOME/compose.env"
}

setting() { grep -E "^$1=" "$SETUHAUL_HOME/settings.env" 2>/dev/null | tail -1 | cut -d= -f2- || true; }

write_caddy_env() {    # /demo/ password for Caddy, from settings.env (load-env.sh keeps it out of the app's .env)
  local u h; u="$(setting DEMO_USER)"; h="$(setting DEMO_PASS_HASH)"   # without both, /demo/ stays locked
  if [ -n "$u" ] && [ -n "$h" ]; then
    case "$u$h" in *"'"*) echo "DEMO_USER / DEMO_PASS_HASH must not contain a single quote"; exit 1 ;; esac
    ( umask 077; printf "DEMO_USER='%s'\nDEMO_PASS_HASH='%s'\n" "$u" "$h" > "$SETUHAUL_HOME/caddy.env" )   # quoted: no $ expansion
  else
    rm -f "$SETUHAUL_HOME/caddy.env"
  fi
}

sync_portal() {        # the static portal served at / : only the site's own files, never the repo, .git or deploy/
  local P="$SETUHAUL_HOME/portal" N="$SETUHAUL_HOME/portal.new"
  rm -rf "$N"; mkdir -p "$N" "$P"
  ( cd "$SRC" && for f in *.html *.js *.css playground_bundle.json; do [ -f "$f" ] && cp "$f" "$N/"; done
    [ -d videos ] && cp -r videos "$N/" ) || true
  find "$P" -mindepth 1 -delete                       # in place: Caddy bind-mounts this folder
  cp -r "$N"/. "$P"/ && rm -rf "$N" && chmod -R a+rX "$P"
  echo "portal: $(find "$P" -type f | wc -l) files"
}

echo "== build setuhaul-app:$NEW_TAG"
docker image inspect "setuhaul-app:$NEW_TAG" >/dev/null 2>&1 || docker build -f deploy/server/Dockerfile -t "setuhaul-app:$NEW_TAG" .
bash "$SRC/deploy/server/load-env.sh"
write_caddy_env
sync_portal

echo "== start $NEW_TAG (previous: ${PREV_TAG:-none})"
write_compose_env "$NEW_TAG"
compose up -d --remove-orphans --force-recreate caddy     # caddy re-reads caddy.env and the Caddyfile
compose up -d --remove-orphans
if bash "$SRC/deploy/server/healthcheck.sh" --wait 120; then
  echo "$NEW_TAG" > "$SETUHAUL_HOME/APP_TAG"
  docker images setuhaul-app --format '{{.Tag}}' | grep -v -e "^$NEW_TAG\$" -e "^${PREV_TAG:-none}\$" | xargs -r -I{} docker rmi "setuhaul-app:{}" >/dev/null 2>&1 || true
  echo "DEPLOYED $NEW_TAG"
  exit 0
fi

echo "== ROLLBACK: $NEW_TAG failed /readyz"
compose logs --tail 40 app || true
if [ -z "$PREV_TAG" ]; then echo "no previous version to roll back to (first deploy): fix the error above"; exit 1; fi
git reset -q --hard "$PREV_COMMIT"
write_compose_env "$PREV_TAG"
compose up -d --remove-orphans
bash "$SRC/deploy/server/healthcheck.sh" --wait 120 && echo "ROLLED BACK to $PREV_TAG" || echo "rollback also unhealthy: see logs"
exit 1
