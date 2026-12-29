# terraform test: no account and no network are used, AWS is a stand-in.
mock_provider "aws" {
  mock_resource "aws_iam_role" {
    defaults = { arn = "arn:aws:iam::123456789012:role/mock" }
  }
  mock_resource "aws_lambda_function" {
    defaults = { arn = "arn:aws:lambda:ap-south-1:123456789012:function:mock" }
  }
  mock_resource "aws_s3_bucket" {
    defaults = { arn = "arn:aws:s3:::mock" }
  }
}

variables {
  account_id = "123456789012"
  run_id     = "r12261530"
  expires_at = "2030-01-01T18:00:00Z"
}

run "watches_exactly_one_run" {
  command = apply

  assert {
    condition = aws_lambda_function.guard.environment[0].variables == tomap({
      PROJECT = "chat-load-test", RUN_ID = "r12261530", EXPIRES_AT = "2030-01-01T18:00:00Z"
    })
    error_message = "The function must know the project, the run and the time."
  }
  assert {
    condition     = aws_scheduler_schedule.expiry.schedule_expression == "rate(5 minutes)" && aws_scheduler_schedule.expiry.start_date == var.expires_at
    error_message = "It must start at the expiry time and repeat every 5 minutes."
  }
  assert {
    condition     = aws_scheduler_schedule.expiry.end_date == null || aws_scheduler_schedule.expiry.end_date == ""
    error_message = "It must not stop by itself."
  }
  assert {
    condition     = jsondecode(aws_scheduler_schedule.expiry.target[0].input) == { mode = "delete" }
    error_message = "The schedule must delete, not only list."
  }
}

run "may_delete_only_with_both_tags" {
  command = apply

  assert {
    condition = alltrue([
      for s in jsondecode(aws_iam_role_policy.guard.policy).Statement :
      s.Condition.StringEquals == {
        "aws:ResourceTag/project" = "chat-load-test"
        "aws:ResourceTag/run_id"  = "r12261530"
      }
      if startswith(s.Sid, "Delete")
    ])
    error_message = "A deletion is allowed without both tags."
  }
  assert {
    condition = alltrue([
      for action in flatten([
        for s in jsondecode(aws_iam_role_policy.guard.policy).Statement : s.Action if !startswith(s.Sid, "Delete")
      ]) : can(regex(":(Describe|List)|^logs:", action))
    ])
    error_message = "A statement without a tag condition may do more than look."
  }
}

run "deletes_after_the_approved_time_also_if_it_is_long" {
  command = apply
  variables {
    expires_at = timeadd("2030-01-01T10:00:00Z", "28800s")
  }

  assert {
    condition     = aws_scheduler_schedule.expiry.start_date == "2030-01-01T18:00:00Z" && aws_scheduler_schedule.expiry.state != "DISABLED"
    error_message = "The clock has another time than the approval."
  }
  assert {
    # Nothing in it knows the control host or the load tool.
    condition     = join(" ", keys(aws_lambda_function.guard.environment[0].variables)) == "EXPIRES_AT PROJECT RUN_ID"
    error_message = "The switch depends on something else."
  }
}

run "keeps_evidence_for_three_days" {
  command = apply

  assert {
    condition = one([
      for r in aws_s3_bucket_lifecycle_configuration.artifacts.rule : r.expiration[0].days if r.filter[0].prefix == "runs/"
    ]) == 3
    error_message = "The evidence must go after 3 days."
  }
}

run "roles_get_the_limit" {
  command = apply
  variables {
    permissions_boundary = "some-limit"
  }
  assert {
    condition = alltrue([
      for r in [aws_iam_role.guard, aws_iam_role.scheduler] : r.permissions_boundary == "arn:aws:iam::123456789012:policy/some-limit"
    ])
    error_message = "A role is without the limit."
  }
}

run "refuses_a_bad_run_id" {
  command = plan
  variables {
    run_id = "*"
  }
  expect_failures = [var.run_id]
}

run "refuses_a_bad_time" {
  command = plan
  variables {
    expires_at = "2030-01-01 18:00"
  }
  expect_failures = [var.expires_at]
}
