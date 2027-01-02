#!/usr/bin/env bash
# Pass an existing, short workspace directory, not an instance. This probe
# always allocates its own pair and retains the stopped data and server logs.
set -euo pipefail
umask 077
unset MYSQL_PWD MYSQL_HOST MYSQL_TCP_PORT MYSQL_UNIX_PORT REDISCLI_AUTH
[[ $# == 1 && -d $1 ]] || { echo "usage: $0 WORKSPACE" >&2; exit 2; }
ctl=$(dirname "$(realpath "$0")")/dependencies.sh
work=$(mktemp -d -- "$(realpath "$1")/probe.XXXXXXXX")
dir=$work/db
echo "probe directory: $dir"
sql() {
    timeout 5 mysql --no-defaults --no-login-paths --protocol=socket \
        --socket="$dir/mysql.sock" -uroot -NBe "$1" soak
}
redis() { timeout 5 redis-cli --raw -s "$dir/redis.sock" "$@"; }
empty() {
    [[ $(sql "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='soak'") == 0 &&
       $(redis DBSIZE) == 0 ]]
}
restart() {
    local mysql_pid redis_pid
    mysql_pid=$(<"$dir/mysql.pid")
    redis_pid=$(<"$dir/redis.pid")
    "$ctl" restart "$dir"
    [[ $(<"$dir/mysql.pid") != "$mysql_pid" && $(<"$dir/redis.pid") != "$redis_pid" ]]
}

date -u +%FT%T.%NZ
"$ctl" start "$dir"
trap '"$ctl" stop "$dir"' EXIT
empty
restart
empty
echo 'empty restart passed'
token=$(< /proc/sys/kernel/random/uuid)
sql "CREATE TABLE hf_probe(value VARCHAR(36) PRIMARY KEY) ENGINE=InnoDB; INSERT INTO hf_probe VALUES ('$token')"
[[ $(redis SET hf_probe "$token" NX) == OK ]]
restart
[[ $(sql 'SELECT value FROM hf_probe') == "$token" && $(redis GET hf_probe) == "$token" ]]
echo "synthetic data survived restart: $token"
"$ctl" stop "$dir"
trap - EXIT
date -u +%FT%T.%NZ
