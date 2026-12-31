# Notes

Team: Ramazan Dinmukhamed, IT-2405 (solo)

**How to run my image:** from a clone of this repository:

```bash
export IMAGE=ghcr.io/dimash-gif/cdc-lab2:92043efbc4b6b18d4a6cfcf2bda8b93bcdb68b71
docker pull $IMAGE
docker compose up -d
curl -X POST localhost:8001/say -d '{"text": "hi"}'
curl localhost:8002/log
docker compose down
```

**One design decision and why:** Each node keeps one outgoing queue per peer, and a background thread sends it
in order. An item leaves the queue only after the peer confirms it. Every item has a sequence number, and the
receiver accepts only the next expected one, so a retry cannot create a duplicate or change the order. Chat,
store, money and snapshot markers share this queue, because a snapshot marker must not overtake money that was
sent before it. The cost: everything is in memory, so if one node restarts alone, its peers ignore its new messages.

**One bug I had, how I found it, and a link to the commit that fixed it:** The tests passed, but the `publish` job
failed. At the end of its log in the Actions tab I found `error from registry: denied`. I fixed it by rerunning the failed job.No commit was needed. The run: https://github.com/dimash-gif/cdc-lab2/actions/runs/53042711992
