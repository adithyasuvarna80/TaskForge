# Generated manually for TaskForge composite Job filtering indexes.

from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("forge", "0002_dlq_replay_generation"),
    ]

    operations = [
        migrations.AddIndex(
            model_name="job",
            index=models.Index(
                fields=["queue", "state", "-id"],
                name="idx_job_queue_state_id",
            ),
        ),
        migrations.AddIndex(
            model_name="job",
            index=models.Index(
                fields=["task", "state"],
                name="idx_job_task_state",
            ),
        ),
    ]
