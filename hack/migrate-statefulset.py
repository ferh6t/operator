"""Adopt existing PostgreSQL Pods and claims. Defaults to a read-only check."""
import argparse
import json
import subprocess
import time

GROUP = "webapp.ferh6t.github.io/"
LABEL = GROUP + "postgrescluster"


def require(ok, message):
    if not ok:
        raise SystemExit(message)


def owner(obj):
    m = obj["metadata"]
    return dict(apiVersion=obj["apiVersion"], kind=obj["kind"], name=m["name"],
                uid=m["uid"], controller=True, blockOwnerDeletion=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("cluster")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    name = args.cluster

    def kubectl(*cmd, body=None):
        return subprocess.check_output(
            ["kubectl", "--context", args.context, "-n", args.namespace, *cmd],
            input=json.dumps(body) if body else None, text=True)

    def get(resource):
        raw = kubectl("get", resource, "--ignore-not-found", "-o", "json")
        obj = json.loads(raw) if raw else None
        require(not obj or not obj["metadata"].get("deletionTimestamp"),
                f"{resource} is terminating")
        return obj

    pg = get("pgc/" + name)
    require(pg, "Cluster not found")
    sts = get("sts/" + name)
    if sts:
        require(sts["metadata"].get("ownerReferences") == [owner(pg)],
                "StatefulSet ownership mismatch")
        require(any(c["reason"] == "MigrationRequired" and c["status"] == "True"
                    for c in pg["status"]["conditions"]), "Expected MigrationRequired")
        count = sts["spec"]["replicas"]
        require(count > 0 and sts["status"].get("readyReplicas") == count
                and pg["spec"]["replicas"] >= count, "Resolve readiness or scale-down first")
        uid = sts["metadata"]["uid"]
    else:
        first = get("pgi/" + name + "-0")
        require(first, "No migration to resume")
        labels = first["metadata"].get("annotations", {})
        require(GROUP + "legacy-uid" in labels, "Missing migration record")
        uid = labels[GROUP + "legacy-uid"]
        count = int(labels[GROUP + "legacy-count"])

    plan = []
    for index in range(count):
        member = f"{name}-{index}"
        claim = "data-" + member
        pod, pvc = get("pod/" + member), get("pvc/" + claim)
        require(pod and pvc and pvc["status"]["phase"] == "Bound", f"Check {member} storage")
        require(any(v["name"] == "data" and v.get("persistentVolumeClaim", {}).get("claimName") == claim
                    for v in pod["spec"]["volumes"]), f"Unexpected mount on {member}")
        instance = get("pgi/" + member)
        record = {GROUP + "legacy-uid": uid, GROUP + "legacy-count": str(count),
                  GROUP + "claim-uid": pvc["metadata"]["uid"], GROUP + "pod-uid": pod["metadata"]["uid"]}
        if instance:
            m = instance["metadata"]
            require(m.get("ownerReferences") == [owner(pg)] and
                    all(m.get("annotations", {}).get(k) == v for k, v in record.items()),
                    f"Unexpected existing instance or changed identity for {member}")
        else:
            require(sts, "Missing staged instance")
        for obj in (pod, pvc):
            m = obj["metadata"]
            refs = m.get("ownerReferences", [])
            require(m["labels"][LABEL] == name and
                    (refs == [owner(sts)] if sts else refs in ([], [owner(instance)])),
                    f"Unexpected owner or label on {m['name']}")
        spec = dict(clusterName=name, configHash=pod["metadata"]["annotations"][GROUP + "config-hash"],
                    image=next(c["image"] for c in pod["spec"]["containers"] if c["name"] == "postgres"))
        require(not instance or instance["spec"] == spec, "Instance spec changed")
        manifest = dict(apiVersion=pg["apiVersion"], kind="PostgresInstance", spec=spec,
                        metadata=dict(name=member, namespace=args.namespace, labels={LABEL: name},
                                      annotations=record, ownerReferences=[owner(pg)]))
        plan.append((instance, manifest, pvc, pod))
        print(f"Adopt {member} with {claim} ({pvc['metadata']['uid']})")
    print(f"Desired members: {pg['spec']['replicas']}, legacy members: {count}")
    if not args.apply:
        print("Read-only check complete. No changes made.")
        return

    # Stage all instance identities while the StatefulSet guard is active.
    # The instance controller refuses to modify a foreign-owned Pod or claim.
    staged = []
    for instance, manifest, pvc, pod in plan:
        if not instance:
            instance = json.loads(kubectl("create", "-f", "-", "-o", "json", body=manifest))
        staged.append((instance, pvc, pod))
    if sts:
        require(owner(get("sts/" + name)) == owner(sts) and
                get("pgc/" + name)["metadata"]["generation"] == pg["metadata"]["generation"],
                "Cluster changed during preflight")
        kubectl("delete", "sts/" + name, "--cascade=orphan", "--wait=true", "--timeout=90s")

    for instance, pvc, pod in staged:
        # Attach storage first. Never adopt a replacement object or overwrite another owner.
        for kind, original in (("pvc", pvc), ("pod", pod)):
            resource = kind + "/" + original["metadata"]["name"]
            for attempt in range(30):
                live = get(resource)
                require(live and live["metadata"]["uid"] == original["metadata"]["uid"],
                        f"Identity changed for {resource}")
                refs = live["metadata"].get("ownerReferences", [])
                if refs == [owner(instance)]:
                    break
                if refs and refs[0]["uid"] == uid:
                    time.sleep(1)
                    continue
                require(not refs, f"Unexpected owner for {resource}")
                patch = {"metadata": {"resourceVersion": live["metadata"]["resourceVersion"],
                                      "ownerReferences": [owner(instance)]}}
                kubectl("patch", resource, "--type=merge", "-p", json.dumps(patch))
                require(get(resource)["metadata"]["ownerReferences"] == [owner(instance)],
                        f"Verify {resource} ownership")
                break
            else:
                raise SystemExit(f"Still waiting for orphan propagation on {resource}")
            print(f"Verified {resource} ownership")


if __name__ == "__main__":
    main()
