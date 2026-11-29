#!/bin/sh
# Submit the Flink jobs that are not already running.
#
# Flink keeps no jobs across a restart, so after a reboot or cluster restart
# the jobs must be resubmitted. Submitting blindly (the old Dockerfile CMD)
# created duplicates whenever this container was recreated while the jobs were
# still running. This checks the cluster first and only submits missing jobs.
#
# Runs as the flink-gtfs-processor container's command. Each submitted job's
# client stays attached; when they have all exited (a job failed or the cluster
# went away) the container exits and its restart policy runs this again.
set -u
JM="${FLINK_MASTER:-flink-jobmanager:8081}"
cd /opt/flink_job

# job script -> sink table name (Flink names jobs insert-into_..._<sink>)
JOBS="src/flink_schedule_job.py:schedule_adherence src/flink_analytics.py:processed_metrics src/flink_batch_analytics.py:agg_metrics"

echo "Waiting for Flink at $JM with free task slots..."
until python - "$JM" <<'EOF'
import json, sys, urllib.request
try:
    o = json.load(urllib.request.urlopen(f"http://{sys.argv[1]}/overview", timeout=5))
    sys.exit(0 if o.get("taskmanagers", 0) >= 1 else 1)
except Exception:
    sys.exit(1)
EOF
do sleep 5; done

python -m src.main  # create Kafka topics if missing

running=$(python - "$JM" <<'EOF'
import json, sys, urllib.request
jobs = json.load(urllib.request.urlopen(f"http://{sys.argv[1]}/jobs/overview", timeout=10))["jobs"]
print(" ".join(j["name"].rsplit(".", 1)[-1] for j in jobs if j["state"] in ("RUNNING", "CREATED", "INITIALIZING", "RESTARTING")))
EOF
)
echo "Already running: ${running:-none}"

pids=""
for entry in $JOBS; do
    script="${entry%%:*}"; sink="${entry##*:}"
    case " $running " in
        *" $sink "*) echo "skip   $sink (already running)" ;;
        *) echo "submit $sink ($script)"
           flink run -m "$JM" -py "$script" &
           pids="$pids $!" ;;
    esac
done

if [ -z "$pids" ]; then
    echo "All jobs already running; nothing to submit."
    # Stay up so the restart policy doesn't loop; re-check every 5 minutes and
    # exit (triggering a re-run) if any job has disappeared.
    while sleep 300; do
        n=$(python - "$JM" <<'EOF'
import json, sys, urllib.request
try:
    jobs = json.load(urllib.request.urlopen(f"http://{sys.argv[1]}/jobs/overview", timeout=10))["jobs"]
    print(sum(j["state"] == "RUNNING" for j in jobs))
except Exception:
    print(0)
EOF
)
        [ "$n" -ge 3 ] || { echo "Only $n jobs running; exiting to resubmit."; exit 1; }
    done
fi
wait $pids
echo "All job clients exited."
exit 1
