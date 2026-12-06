# Generated manually for TaskForge Phase 4.1 DLQ replay history preservation.

from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ("forge", "0001_initial"),
    ]

    operations = [
        migrations.AddField(
            model_name="job",
            name="replay_count",
            field=models.PositiveIntegerField(default=0),
        ),
        migrations.AddConstraint(
            model_name="job",
            constraint=models.CheckConstraint(
                condition=models.Q(("replay_count__gte", 0)),
                name="chk_job_replay_count_gte_0",
            ),
        ),
        migrations.AddField(
            model_name="attempt",
            name="generation",
            field=models.PositiveIntegerField(default=0),
        ),
        migrations.RemoveConstraint(
            model_name="attempt",
            name="uq_attempt_job_number",
        ),
        migrations.AddConstraint(
            model_name="attempt",
            constraint=models.UniqueConstraint(
                fields=("job", "generation", "attempt_number"),
                name="uq_attempt_job_generation_number",
            ),
        ),
        migrations.AddConstraint(
            model_name="attempt",
            constraint=models.CheckConstraint(
                condition=models.Q(("generation__gte", 0)),
                name="chk_attempt_generation_gte_0",
            ),
        ),
    ]
