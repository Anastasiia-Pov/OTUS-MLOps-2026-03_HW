from pathlib import Path
from types import SimpleNamespace

import pendulum
from airflow.models import DagBag
from airflow.timetables.base import TimeRestriction


def test_project_dags_import_and_keep_failure_visible():
    path = Path(__file__).resolve().parents[1] / "dags"
    bag = DagBag(dag_folder=str(path), include_examples=False)
    assert not bag.import_errors
    expected_files = {
        "final_fraud_cleaning": "data_cleaning_pipeline.py",
        "final_fraud_training": "training_pipeline.py",
        "final_fraud_ab_test": "ab_test_pipeline.py",
        "final_fraud_stream": "streaming_pipeline.py",
    }
    assert {dag_id: Path(dag.fileloc).name for dag_id, dag in bag.dags.items()} == expected_files
    cleaning = bag.dags["final_fraud_cleaning"]
    training = bag.dags["final_fraud_training"]
    comparison_dag = bag.dags["final_fraud_ab_test"]
    for dag in (cleaning, training):
        restriction = TimeRestriction(
            earliest=pendulum.datetime(2026, 1, 8, 12, tz="Europe/Moscow"),
            latest=None,
            catchup=True,
        )
        first = dag.timetable.next_dagrun_info(
            last_automated_data_interval=None, restriction=restriction,
        )
        following = dag.timetable.next_dagrun_info(
            last_automated_data_interval=first.data_interval, restriction=restriction,
        )
        assert first.run_after.in_timezone("Europe/Moscow") == pendulum.datetime(
            2026, 1, 18, tz="Europe/Moscow",
        )
        assert following.run_after == first.run_after.add(weeks=1)

    assert cleaning.get_task("clean_data").main_python_file_uri.endswith("/src/clean_data.py")
    trigger = training.get_task("trigger_ab_test")
    assert trigger.trigger_dag_id == comparison_dag.dag_id
    assert trigger.upstream_task_ids == {"train", "delete_cluster"}
    assert trigger.trigger_rule == "all_success"
    assert trigger.wait_for_completion
    assert comparison_dag.schedule_interval is None
    assert comparison_dag.get_task("ab_test").upstream_task_ids == {"create_cluster"}

    for dag in bag.dags.values():
        assert dag.get_task("delete_cluster").trigger_rule == "all_done"
        assert dag.get_task("propagate_failure").trigger_rule == "one_failed"
        final_task = "trigger_ab_test" if dag is training else "delete_cluster"
        assert {task.task_id for task in dag.leaves} == {final_task, "propagate_failure"}

    comparison = comparison_dag.get_task("ab_test")
    env = comparison_dag.get_template_env()
    example = {"AB_TEST_AUTO_PROMOTE": "true", "S3_BUCKET_NAME": "test"}
    context = {"var": SimpleNamespace(value=example)}
    assert env.from_string(comparison.args[1]).render(context).endswith("/validation_data")
    assert env.from_string(comparison.args[-1]).render(context) == "--auto-promote"
    example["AB_TEST_AUTO_PROMOTE"] = "false"
    assert env.from_string(comparison.args[-1]).render(context) == "--report-only"
