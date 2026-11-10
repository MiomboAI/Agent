#!/bin/bash
BASE=/root/eval-agentic-knowledge
BRIEF=$(cat $BASE/brief.txt)
for run in T1 T2 T3 C1 C2; do
  setsid bash -c "cd $BASE/runs/$run; start=\$(date +%s); timeout 1500 agy --dangerously-skip-permissions --model gemini-4-argon-high --print=\"$BRIEF\" > $BASE/$run.out 2>&1 </dev/null; echo EXIT=\$? SECONDS=\$(( \$(date +%s) - start )) > $BASE/$run.done" &
done
wait
echo ALL_DONE > $BASE/all.done
