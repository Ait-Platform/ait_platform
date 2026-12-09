# app/cli.py
import click
from flask.cli import with_appcontext
from app.services.visitors_report import send_daily_visitors_report
from app.jobs.debtors_jobs import run_debtors_billing_job

@click.command("send-visitors-report")
@with_appcontext
def send_visitors_report_cmd():
    send_daily_visitors_report()

@click.command("run-debtors-billing")
@with_appcontext
def run_debtors_billing_cmd():
    run_debtors_billing_job()

@click.command("run-pm-subscriptions")
@click.option("--dry-run", is_flag=True, default=False, help="Preview due PM renewals without performing financial mutations.")
@with_appcontext
def run_pm_subscriptions_cmd(dry_run):
    from app.program_subscriptions import run_pm_monthly_subscription_sweep
    summary = run_pm_monthly_subscription_sweep(trigger="cli", dry_run=bool(dry_run))
    click.echo(f"OK: run-pm-subscriptions {summary}")
    if int(summary.get("errors", 0)) > 0:
        raise SystemExit(1)


@click.command("run-programme-subscriptions")
@click.option("--dry-run", is_flag=True, default=False, help="Preview due renewals across registered programmes without financial mutations.")
@click.option("--programme", "programmes", multiple=True, help="Optional canonical programme slug(s) to run (defaults to all registered programmes).")
@with_appcontext
def run_programme_subscriptions_cmd(dry_run, programmes):
    from app.program_subscriptions import run_all_programme_subscription_sweeps
    try:
        summary = run_all_programme_subscription_sweeps(
            program_slugs=list(programmes) if programmes else None,
            trigger="cli",
            dry_run=bool(dry_run),
        )
    except ValueError as exc:
        raise click.BadParameter(str(exc), param_hint="--programme")
    for slug, psum in (summary.get("programmes") or {}).items():
        click.echo(f"PROGRAMME[{slug}]: {psum}")
    click.echo(f"OK: run-programme-subscriptions {summary}")
    if int(summary.get("errors", 0)) > 0:
        raise SystemExit(1)


def register_cli(app):
    app.cli.add_command(send_visitors_report_cmd)
    app.cli.add_command(run_debtors_billing_cmd)
    app.cli.add_command(run_pm_subscriptions_cmd)
    app.cli.add_command(run_programme_subscriptions_cmd)
