#!/usr/bin/env bash
# Linux. Run as an ordinary user, with MySQL 8.4 and Redis 8 on PATH.
# "start" creates a new private directory. Reuse it only via stop/start
# or restart. There is deliberately no cleanup, import or remote mode.
set -euo pipefail
umask 077
unset MYSQL_PWD MYSQL_HOST MYSQL_TCP_PORT MYSQL_UNIX_PORT REDISCLI_AUTH

die() { echo "soak: $*" >&2; exit 1; }
[[ $# == 2 && $1 =~ ^(start|stop|restart|status)$ ]] ||
    die "usage: $0 start|stop|restart|status /absolute/new-directory"
(( EUID != 0 )) || die "run unprivileged"
dir=$2
[[ $dir == /* && $(realpath -m -- "$dir") == "$dir" && ${#dir} -le 80 ]] ||
    die "require a short absolute path without symlinks"
for cmd in mysql mysqladmin mysqld redis-cli redis-server timeout flock; do
    command -v "$cmd" >/dev/null || die "missing $cmd"
done
base=$(dirname "$(dirname "$(realpath "$(command -v mysqld)")")")
[[ $(mysqld --no-defaults --version) == *" Ver 8.4."* ]] || die "require MySQL 8.4"
[[ $(redis-server --version) == *" v=8."* ]] || die "require Redis 8"

mysql_opts=(--no-defaults --no-login-paths --protocol=socket --socket="$dir/mysql.sock" -uroot --connect-timeout=2)
server_opts=(--no-defaults --basedir="$base" --datadir="$dir/mysql"
    --socket="$dir/mysql.sock" --pid-file="$dir/mysql.pid" --log-error="$dir/mysql.log"
    --skip-networking --mysqlx=0 --skip-log-bin --secure-file-priv=NULL)
sql() { timeout 5 mysql "${mysql_opts[@]}" -NBe "$1"; }
redis() { timeout 5 redis-cli --raw -s "$dir/redis.sock" "$@"; }

if [[ $1 == start && ! -e $dir ]]; then
    mkdir -m 700 -- "$dir"
    mkdir "$dir/mysql" "$dir/redis"
    mysqld "${server_opts[@]}" --initialize-insecure
    printf '%s\n' "$dir" > "$dir/.hf-soak"
fi
[[ -O $dir && -d $dir && $(stat -c %a "$dir") == 700 &&
   -O $dir/.hf-soak && -f $dir/.hf-soak && ! -L $dir/.hf-soak &&
   $(stat -c %a "$dir/.hf-soak") == 600 && $(<"$dir/.hf-soak") == "$dir" ]] ||
    die "unrecognized instance directory"
exec 9<"$dir/.hf-soak"
if [[ $1 == status ]]; then flock -sn 9; else flock -n 9; fi || die "another operation in progress"
for svc in mysql redis; do
    [[ -O $dir/$svc && -d $dir/$svc && ! -L $dir/$svc ]] || die "foreign data path"
    for ext in sock sock.lock pid log; do
        [[ ! -L $dir/$svc.$ext ]] || die "unexpected symlink"
    done
done

# Check local process identity before issuing even an administrative query.
owned() {
    local name=$1 binary=$2 pid
    [[ -S $dir/$name.sock && -O $dir/$name.sock && -f $dir/$name.pid && -O $dir/$name.pid ]] || return 1
    pid=$(<"$dir/$name.pid")
    [[ $pid =~ ^[1-9][0-9]*$ && -O /proc/$pid &&
       /proc/$pid/exe -ef $(command -v "$binary") &&
       /proc/$pid/cwd -ef $dir/$name ]]
}
mysql_ok() {
    owned mysql mysqld &&
        [[ $(sql "SELECT @@datadir, @@socket, @@skip_networking, @@log_bin") == \
            "$dir/mysql/"$'\t'"$dir/mysql.sock"$'\t1\t0' ]]
}
redis_ok() {
    owned redis redis-server &&
        [[ $(redis CONFIG GET dir) == $'dir\n'"$dir/redis" &&
           $(redis CONFIG GET unixsocket) == $'unixsocket\n'"$dir/redis.sock" &&
           $(redis CONFIG GET port) == $'port\n0' &&
           $(redis CONFIG GET appendonly) == $'appendonly\nyes' &&
           $(redis CONFIG GET appendfsync) == $'appendfsync\nalways' ]]
}
stop() {
    for name in mysql redis; do
        if [[ -e $dir/$name.sock || -e $dir/$name.pid ]]; then
            "${name}_ok" || die "refusing to stop unverified $name"
            case $name in
                mysql) timeout 45 mysqladmin "${mysql_opts[@]}" shutdown ;;
                redis) redis shutdown ;;
            esac
            for ((i=0; i<200; i++)); do
                [[ -e $dir/$name.sock || -e $dir/$name.pid ]] || break
                sleep .1
            done
            [[ ! -e $dir/$name.sock && ! -e $dir/$name.pid ]] || die "$name did not stop"
        fi
    done
}
if [[ $1 == stop || $1 == restart ]]; then stop; fi
if [[ $1 == start || $1 == restart ]]; then
    for name in mysql redis; do
        [[ ! -e $dir/$name.sock && ! -e $dir/$name.pid ]] || die "existing $name, check status"
    done
    mysqld "${server_opts[@]}" --daemonize 9<&-
    mysql_ok || die "MySQL identity check failed"
    sql "CREATE DATABASE IF NOT EXISTS soak"
    redis-server --port 0 --unixsocket "$dir/redis.sock" --unixsocketperm 600 \
        --dir "$dir/redis" --pidfile "$dir/redis.pid" --logfile "$dir/redis.log" \
        --appendonly yes --appendfsync always --save '' --daemonize yes 9<&-
    for ((i=0; i<200; i++)); do
        redis_ok && break
        sleep .1
    done
fi
if [[ $1 != stop ]]; then
    mysql_ok && redis_ok || die "instance check failed"
    printf 'mysql_pid=%s redis_pid=%s\n' "$(<"$dir/mysql.pid")" "$(<"$dir/redis.pid")"
    sql "SELECT VERSION(), @@socket, @@skip_networking, @@log_bin, COUNT(*) FROM information_schema.tables WHERE table_schema='soak'"
    redis INFO server | grep '^redis_version:'
    redis DBSIZE
fi
