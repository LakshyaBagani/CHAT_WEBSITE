# How the control host looks at a program that has stopped, and starts it again.
# It has two orders and no other: each is a document of Systems Manager that calls
# hosts/repair.sh with the name of a program and a token. Only axes250 has this.

locals {
  repairs = var.profile == "axes250"

  # What may be started again, by the role of the machine. The databases that AWS
  # runs, the workers and the control host are not in it, and their machines
  # cannot even be asked. boot.sh gives each machine its own part of the list.
  repairable = {
    app       = ["gateway", "connection", "chat", "user", "group", "presence", "media", "notification", "call"]
    cassandra = ["cassandra"]
    kafka     = ["kafka", "zookeeper"]
    media     = ["livekit", "coturn"]
  }
  answering = local.repairs ? toset(keys(local.repairable)) : toset([])

  # The longest that an order may take, in seconds: see hosts/repair.sh.
  orders = local.repairs ? { diagnose = 90, restart = 300 } : {}
}

resource "aws_ssm_document" "repair" {
  for_each        = local.orders
  name            = "chat-load-${var.run_id}-${each.key}"
  document_type   = "Command"
  document_format = "JSON"
  target_type     = "/AWS::EC2::Instance"
  content = jsonencode({
    schemaVersion = "2.2"
    description   = "Load test ${var.run_id}: ${each.key} one program"
    parameters = {
      service = {
        type          = "String"
        description   = "The name of the program"
        allowedValues = flatten(values(local.repairable))
      }
      token = {
        type           = "String"
        description    = "The same token never does anything twice"
        allowedPattern = "^[a-z0-9-]{8,64}$"
      }
    }
    # Neither parameter can have a character that means something to a shell.
    mainSteps = [{
      name   = "repair"
      action = "aws:runShellScript"
      inputs = {
        timeoutSeconds = tostring(each.value)
        runCommand     = ["/usr/local/bin/repair.sh ${each.key} '{{ service }}' '{{ token }}'"]
      }
    }]
  })
}

# ---- Rights ----

# The machines with programs that can be repaired may take an order and answer it.
# Without the data channels of ssmmessages nobody can open a shell this way.
resource "aws_iam_role_policy" "answer" {
  for_each = local.answering
  name     = "answer-orders"
  role     = aws_iam_role.machine[each.key].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid    = "Answer"
      Effect = "Allow"
      Action = [
        "ssm:UpdateInstanceInformation",
        "ssmmessages:CreateControlChannel", "ssmmessages:OpenControlChannel",
        "ec2messages:AcknowledgeMessage", "ec2messages:DeleteMessage", "ec2messages:FailMessage",
        "ec2messages:GetEndpoint", "ec2messages:GetMessages", "ec2messages:SendReply",
      ]
      Resource = "*" # AWS knows no smaller one for most of these
    }]
  })
}

# The control host may give these two orders, only to these machines, and only
# while they have the tags. Both statements are needed: one for the order, one for
# the machine.
resource "aws_iam_role_policy" "order" {
  count = local.repairs ? 1 : 0
  name  = "give-orders"
  role  = aws_iam_role.machine["control"].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "OnlyTheseOrders"
        Effect   = "Allow"
        Action   = "ssm:SendCommand"
        Resource = [for d in aws_ssm_document.repair : d.arn]
      },
      {
        Sid      = "OnlyTheseMachines"
        Effect   = "Allow"
        Action   = "ssm:SendCommand"
        Resource = [for name, i in aws_instance.node : i.arn if contains(keys(local.repairable), local.nodes[name].role)]
        Condition = { StringEquals = {
          "ssm:resourceTag/run_id" = var.run_id
          "ssm:resourceTag/role"   = keys(local.repairable)
        } }
      },
      {
        Sid      = "Look"
        Effect   = "Allow"
        Action   = ["ssm:DescribeInstanceInformation", "ssm:GetCommandInvocation", "ssm:ListCommands"]
        Resource = "*" # AWS cannot limit these to a machine
      },
    ]
  })
}

# ---- The way to Systems Manager, because nothing leaves this network ----

resource "aws_security_group" "orders" {
  count       = local.repairs ? 1 : 0
  name        = "${local.project}-orders"
  description = "Load test: the way to Systems Manager"
  vpc_id      = aws_vpc.main.id
  tags        = { Name = "${local.project}-orders" }
}

resource "aws_vpc_security_group_ingress_rule" "orders" {
  for_each                     = local.repairs ? setunion(local.answering, ["control"]) : toset([])
  security_group_id            = aws_security_group.orders[0].id
  referenced_security_group_id = aws_security_group.all[each.key].id
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
  description                  = "orders and answers"
}

# Each is billed by the hour, so the dead-man switch deletes them too.
resource "aws_vpc_endpoint" "orders" {
  for_each            = local.repairs ? toset(["ssm", "ssmmessages", "ec2messages"]) : toset([])
  vpc_id              = aws_vpc.main.id
  service_name        = "com.amazonaws.${var.region}.${each.key}"
  vpc_endpoint_type   = "Interface"
  private_dns_enabled = true
  subnet_ids          = [aws_subnet.all["servers"].id]
  security_group_ids  = [aws_security_group.orders[0].id]
  tags                = { Name = "${local.project}-${each.key}" }
}
