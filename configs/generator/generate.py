import json
import os

# Output goes directly to the generator's own parent directory
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PARENT_DIR = os.path.dirname(SCRIPT_DIR)
OUT_DIR = PARENT_DIR
CREDENTIALS_FILE = os.path.join(SCRIPT_DIR, "storage-credentials.json")
os.makedirs(OUT_DIR, exist_ok=True)

with open(CREDENTIALS_FILE) as f:
    STORAGE_CREDENTIALS = json.load(f)

# ── Benchmark tiers ──────────────────────────────────────────────────────
LIGHT = {"benchmark": "110.dynamic-html", "input-size": "test"}
MEDIUM = {"benchmark": "311.compression", "input-size": "test"}

HEAVY = {"benchmark": "411.image-recognition", "input-size": "test"}

GRAPH = {"benchmark": "501.graph-pagerank", "input-size": "xlarge"}

def storage_block(subnet_address: str) -> dict:
    """Builds a platform's storage section from the single shared
    credentials file, only varying the address, each platform's VMs sit
    on a different isolated subnet, so the host's own IP on THAT subnet is
    the only genuinely platform-specific part of this block."""
    return {
        "object": {
            "type": "minio",
            "minio": {
                "address": subnet_address,
                "mapped_port": STORAGE_CREDENTIALS["mapped_port"],
                "access_key": STORAGE_CREDENTIALS["access_key"],
                "secret_key": STORAGE_CREDENTIALS["secret_key"],
                "instance_id": STORAGE_CREDENTIALS["instance_id"],
                "input_buckets": [],
                "output_buckets": [],
                "type": "minio",
            },
        }
    }


DEPLOYMENTS = {
    "momos": {
        "name": "momos",
        "momos": {
            "gatewayUrl": "http://192.168.56.11:4000",
            "momosCli": "momos",
            "docker_registry": {
                "registry": "192.168.56.11:5050",
                "username": "",
                "password": "",
            },
            "storage": storage_block("192.168.56.1:9011"),
        },
    },
    "openfaas": {
        "name": "openfaas",
        "openfaas": {
            "gatewayUrl": "http://192.168.57.10:8080",
            "clusterGateways": [
                "http://192.168.57.21:31112",
                "http://192.168.57.22:31112",
                "http://192.168.57.23:31112",
            ],
            "docker_registry": {
                "registry": "192.168.57.10:5050",
                "username": "",
                "password": "",
            },
            "storage": storage_block("192.168.57.1:9011"),
        },
    },
    "knative": {
        "name": "knative",
        "knative": {
            "gatewayUrl": "http://192.168.58.10:8080",
            "domainSuffix": "192.168.58.10.sslip.io",
            "knCli": "kn",
            "kubeconfigs": {
                "cluster1": "/home/marius/.kube/knative-cluster1.yaml",
                "cluster2": "/home/marius/.kube/knative-cluster2.yaml",
                "cluster3": "/home/marius/.kube/knative-cluster3.yaml",
            },
            "docker_registry": {
                "registry": "192.168.58.10:5050",
                "username": "",
                "password": "",
            },
            "storage": storage_block("192.168.58.1:9011"),
        },
    },
}

BASE_EXPERIMENTS = {
    "update_code": False,
    "update_storage": False,
    "download_results": False,
    "architecture": "x64",
    "system_variant": "container",
    "runtime": {"language": "python", "version": "3.11"},
    "type": "perf-cost",
    "perf-cost": {
        "benchmark": "110.dynamic-html",
        "experiments": ["warm"],
        "input-size": "test",
        "repetitions": 5,
        "concurrent-invocations": 1,
        "memory-sizes": [],
    },
}


def stream_block(workloads, duration=60, seed=42):
    return {"duration": duration, "seed": seed, "workloads": workloads}


def batch_block(workloads):
    return {"workloads": workloads}


def w_stream(tier, rate=1.0):
    return {**tier, "rate": rate}


def w_batch(tier, count=20):
    return {**tier, "count": count}



LOAD_LEVELS = {
    "high": {
        "rate": {"light": 8.0, "medium": 3.0, "heavy": 1.5, "graph": 1.5},
        "batch": {"light": 200, "medium": 100, "heavy": 50, "graph": 50},
    },
    "low": {
        "rate": {"light": 4.0, "medium": 1.5, "heavy": 0.5, "graph": 0.5},
        "batch": {"light": 50, "medium": 25, "heavy": 15, "graph": 15},
    },
}

PLATFORM_LOAD_LEVELS = {
    "knative": ["high", "low"],
    "momos": ["high", "low"],
    "openfaas": ["high", "low"],
}

def build_scenarios(tier_rate: dict, tier_batch: dict) -> dict:
    scenarios = {}

    # 1. Warmup: always gentle regardless of load level
    scenarios["00-warmup"] = {
        "stream": stream_block(
            [w_stream(LIGHT, 0.5), w_stream(MEDIUM, 0.2), w_stream(HEAVY, 0.1), w_stream(GRAPH, 0.1)],
            duration=1800,
        )
    }

    # 2-7. Single-tier stream and batch, one scenario each
    for tier_name, tier in [("light", LIGHT), ("medium", MEDIUM), ("heavy", HEAVY), ("graph", GRAPH)]:
        scenarios[f"01-single-{tier_name}-stream"] = {
            "stream": stream_block([w_stream(tier, tier_rate[tier_name])], duration=600)
        }
        scenarios[f"02-single-{tier_name}-batch"] = {
            "batch": batch_block([w_batch(tier, tier_batch[tier_name])])
        }

    # 8. Mixed stream: all four tiers concurrently, each at its own tier rate
    scenarios["03-mixed-stream"] = {
        "stream": stream_block(
            [
                w_stream(LIGHT, tier_rate["light"]),
                w_stream(MEDIUM, tier_rate["medium"]),
                w_stream(HEAVY, tier_rate["heavy"]),
                w_stream(GRAPH, tier_rate["graph"]),
            ],
            duration=1800,
        )
    }

    # 9. Mixed batch: all four tiers, fired simultaneously
    scenarios["04-mixed-batch"] = {
        "batch": batch_block(
            [
                w_batch(LIGHT, tier_batch["light"]),
                w_batch(MEDIUM, tier_batch["medium"]),
                w_batch(HEAVY, tier_batch["heavy"]),
                w_batch(GRAPH, tier_batch["graph"]),
            ]
        )
    }

    # 10. Combined: both stream and batch sections, all four tiers, in one file
    scenarios["05-combined-stream-and-batch"] = {
        "stream": stream_block(
            [
                w_stream(LIGHT, tier_rate["light"]),
                w_stream(MEDIUM, tier_rate["medium"]),
                w_stream(HEAVY, tier_rate["heavy"]),
                w_stream(GRAPH, tier_rate["graph"]),
            ],
            duration=1800,
        ),
        "batch": batch_block(
            [
                w_batch(LIGHT, tier_batch["light"]),
                w_batch(MEDIUM, tier_batch["medium"]),
                w_batch(HEAVY, tier_batch["heavy"]),
                w_batch(GRAPH, tier_batch["graph"]),
            ]
        ),
    }

    return scenarios


# ── Generate all files ───────────────────────────────────────────────────
count = 0
for platform, deployment_block in DEPLOYMENTS.items():
    for load_level in PLATFORM_LOAD_LEVELS[platform]:

        platform_dir = os.path.join(OUT_DIR, f"{load_level}-load", platform)
        os.makedirs(platform_dir, exist_ok=True)

        scenarios = build_scenarios(
            LOAD_LEVELS[load_level]["rate"], LOAD_LEVELS[load_level]["batch"]
        )

        for scenario_name, scenario_experiments in scenarios.items():
            # Label includes the load level so high/low runs never
            # collide in their output filenames either.
            label = f"{platform}-{load_level}-{scenario_name}"
            labeled_experiments = {}
            for key, block in scenario_experiments.items():
                labeled_experiments[key] = {**block, "label": label}

            experiments = {
                "deployment": platform,
                **BASE_EXPERIMENTS,
                **labeled_experiments,
            }
            full_config = {
                "experiments": experiments,
                "deployment": deployment_block,
            }
            out_path = os.path.join(platform_dir, f"{scenario_name}.json")
            with open(out_path, "w") as f:
                json.dump(full_config, f, indent=2)
            count += 1

print(f"Generated {count} config files across {len(DEPLOYMENTS)} platforms.")
