"""Submit the forecast entry point to SageMaker and retrieve its evidence."""

import gzip
import io
import json
from pathlib import Path
import sys
import tarfile
import time
from urllib.parse import urlparse
import uuid

from phase2.batch import digest


ARTIFACTS = ("metrics.json", "model.json", "predictions.csv")


def code_package():
    data = Path(__file__).with_name("forecast.py").read_bytes()
    buffer = io.BytesIO()
    with gzip.GzipFile(fileobj=buffer, mode="wb", mtime=0) as compressed:
        with tarfile.open(fileobj=compressed, mode="w") as tar:
            entry = tarfile.TarInfo("forecast.py")
            entry.size = len(data)
            tar.addfile(entry, io.BytesIO(data))
    return buffer.getvalue()


def training_request(name, role, image, instance, batch, code_uri, data_uri, output):
    return {
        "TrainingJobName": name,
        "AlgorithmSpecification": {"TrainingImage": image, "TrainingInputMode": "File"},
        "HyperParameters": {"sagemaker_program": "forecast.py", "sagemaker_submit_directory": code_uri,
                            "batch-id": batch},
        "RoleArn": role,
        "InputDataConfig": [{
            "ChannelName": "monthly", "ContentType": "text/csv",
            "DataSource": {"S3DataSource": {"S3DataType": "S3Prefix", "S3Uri": data_uri,
                                           "S3DataDistributionType": "FullyReplicated"}},
        }],
        "OutputDataConfig": {"S3OutputPath": output},
        "ResourceConfig": {"InstanceType": instance, "InstanceCount": 1, "VolumeSizeInGB": 10},
        "StoppingCondition": {"MaxRuntimeInSeconds": 900},
    }


def train_cloud(pipeline, sagemaker, args, batch, input_csv, destination):
    if not args.role.startswith(f"arn:{pipeline.partition}:iam::{pipeline.account}:role/"):
        raise ValueError("SageMaker execution role must belong to the confirmed AWS account")
    registry = args.image.split("/", 1)[0]
    if (f".dkr.ecr.{pipeline.region}." not in registry
            or not registry.endswith((".amazonaws.com", ".amazonaws.com.cn"))):
        raise ValueError("Supply a SageMaker framework training image from the confirmed region")

    code = code_package()
    code_key = f"artifacts/forecast/{digest(code)}/source.tar.gz"
    data = input_csv.read_bytes()
    data_key = f"forecast/{batch}/inputs/{digest(data)}/monthly.csv"
    pipeline.immutable(code_key, code)
    pipeline.immutable(data_key, data)
    name = f"priceintel-{batch[:10]}-{uuid.uuid4().hex[:16]}"
    output = f"{pipeline.uri}/forecast/{batch}/runs"
    request = training_request(name, args.role, args.image, args.instance, batch,
                               f"{pipeline.uri}/{code_key}", f"{pipeline.uri}/{data_key}", output)
    sagemaker.create_training_job(**request)

    print(f"SageMaker job {name}", file=sys.stderr, flush=True)
    while True:
        job = sagemaker.describe_training_job(TrainingJobName=name)
        state = job["TrainingJobStatus"]
        if state == "Completed":
            break
        if state not in {"InProgress", "Stopping"}:
            raise RuntimeError(f"SageMaker job {name} {state}: {job.get('FailureReason', '')}")
        time.sleep(10)

    artifact_uri = job["ModelArtifacts"]["S3ModelArtifacts"]
    location = urlparse(artifact_uri)
    if not artifact_uri.startswith(f"{output}/{name}/"):
        raise ValueError("SageMaker returned an artifact outside its training prefix")
    artifact = pipeline.read(location.path.lstrip("/"))
    if artifact is None:
        raise ValueError(f"SageMaker artifact was missing: {artifact_uri}")
    with tarfile.open(fileobj=io.BytesIO(artifact), mode="r:gz") as tar:
        for member in tar:
            name_in_archive = member.name.removeprefix("./")
            if name_in_archive in ARTIFACTS and member.isfile():
                with tar.extractfile(member) as stream:
                    (destination / name_in_archive).write_bytes(stream.read())
    if not all((destination / name).is_file() for name in ARTIFACTS):
        raise ValueError("SageMaker artifact is missing forecast deliverables")
    report = json.loads((destination / "metrics.json").read_text(encoding="utf-8"))
    if report["batch_id"] != batch or not report["synthetic"]:
        raise ValueError("SageMaker trained against a different batch")
    return report, {"training_job": name, "artifact": artifact_uri, "training_code": f"{pipeline.uri}/{code_key}"}
