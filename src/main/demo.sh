#!/bin/bash
# Kör från src/main:  bash demo.sh
S=mrdemo
tmux kill-session -t $S 2>/dev/null
rm -f mr-out-* mr-[0-9]*-[0-9]* mr-tmp-* mr-out-tmp-*
go build -buildmode=plugin ../mrapps/slowwc.go || exit 1
go build -o mrcoordinator mrcoordinator.go || exit 1
go build -o mrworker mrworker.go || exit 1

tmux new-session -d -s $S -x 220 -y 55
tmux set-option -t $S mouse on
tmux set-option -t $S pane-border-status top
tmux set-option -t $S pane-border-format ' #{pane_title} '

P0=$(tmux display-message -p -t $S '#{pane_id}')
P1=$(tmux split-window -P -F '#{pane_id}' -t $P0); tmux select-layout -t $S tiled
P2=$(tmux split-window -P -F '#{pane_id}' -t $P1); tmux select-layout -t $S tiled
P3=$(tmux split-window -P -F '#{pane_id}' -t $P2); tmux select-layout -t $S tiled

tmux select-pane -t $P0 -T 'COORDINATOR'
tmux select-pane -t $P1 -T 'WORKER 1'
tmux select-pane -t $P2 -T 'WORKER 2'
tmux select-pane -t $P3 -T 'USER: kommandon'

# Kommandona skrivs in men körs INTE, så att du styr start själv med Enter
tmux send-keys -t $P0 './mrcoordinator pg-*.txt'
tmux send-keys -t $P1 './mrworker slowwc.so'
tmux send-keys -t $P2 './mrworker slowwc.so'
tmux send-keys -t $P3 'kill -9'

tmux attach -t $S