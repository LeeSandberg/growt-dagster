"""Growt audit assets for Dagster."""
import numpy as np
from dagster import asset, AssetExecutionContext
from dagster_growt.resources import GrowtResource


@asset
def growt_audit(
    context: AssetExecutionContext,
    growt: GrowtResource,
    train_features_path: str = "train_features.npy",
    deploy_features_path: str = "deploy_features.npy",
) -> dict:
    """Run Growt structural audit and return results as asset."""
    client = growt.get_client()

    train = np.load(train_features_path).tolist()
    deploy = np.load(deploy_features_path).tolist()

    result = client.audit_transfer(features_train=train, features_deploy=deploy)

    context.log.info(f"Growt diagnosis: {result.diagnosis}")
    context.log.info(f"Coverage: {result.coverage_pct}, Oracle: {result.transfer_oracle}")

    return {
        "diagnosis": result.diagnosis,
        "coverage_pct": result.coverage_pct,
        "transfer_oracle": result.transfer_oracle,
        "safe_to_deploy": result.safe_to_deploy,
    }
