# Who may connect to whom. Only the control host can be reached from outside, by
# SSH and only from the operator's address. It alone reaches the ports with
# metrics, login codes and logs.

locals {
  machines = ["app", "bookie", "kafka", "media", "worker", "control"]

  # The ports of the services on an app server: 80nn for HTTP, 90nn for gRPC and
  # 91nn for metrics. nn is the last part of the admin port that the service has
  # in the local setup (deploy/README.md), so User's admin port is 9106.
  rules = concat(
    # first-look.sh makes a group call from the control host.
    [
      { to = "media", from = "control", protocol = "tcp", ports = [7881, 7881], why = "LiveKit: media over TCP, for the first look" },
      { to = "media", from = "control", protocol = "udp", ports = [7882, 7892], why = "LiveKit: media, for the first look" },
    ],
    [for m in local.machines : { to = m, from = "control", protocol = "tcp", ports = [7071, 7071], why = "load agent" } if m != "control"],
    [for m in local.machines : { to = m, from = "control", protocol = "tcp", ports = [22, 22], why = "SSH through the control host" } if m != "control"],
    [
      { to = "app", from = "worker", protocol = "tcp", ports = [8080, 8080], why = "the gateway, for the test users" },
      { to = "app", from = "control", protocol = "tcp", ports = [8080, 8080], why = "the gateway, for checks" },
      { to = "app", from = "control", protocol = "tcp", ports = [9101, 9111], why = "metrics and login codes of the services" },
      { to = "app", from = "control", protocol = "tcp", ports = [9901, 9901], why = "metrics of the gateway" },
      { to = "app", from = "app", protocol = "tcp", ports = [9001, 9001], why = "Chat, from other servers" },
      { to = "app", from = "app", protocol = "tcp", ports = [9004, 9004], why = "Connection, from other servers" },
      { to = "app", from = "media", protocol = "tcp", ports = [8011, 8011], why = "Call, for the messages of LiveKit" },

      # Port 9500 of the bridge has no rule: only Chat on the same machine may use it.
      { to = "bookie", from = "app", protocol = "tcp", ports = [3181, 3181], why = "entries, from the bridges" },
      { to = "bookie", from = "bookie", protocol = "tcp", ports = [3181, 3181], why = "copies, when a bookie stays away" },
      { to = "bookie", from = "control", protocol = "tcp", ports = [3181, 3181], why = "is it there?" },
      { to = "bookie", from = "control", protocol = "tcp", ports = [8000, 8000], why = "metrics" },
      { to = "kafka", from = "bookie", protocol = "tcp", ports = [2181, 2181], why = "ZooKeeper, which knows the bookies" },

      { to = "kafka", from = "app", protocol = "tcp", ports = [9092, 9092], why = "Kafka" },
      { to = "kafka", from = "app", protocol = "tcp", ports = [2181, 2181], why = "ZooKeeper" },
      { to = "kafka", from = "control", protocol = "tcp", ports = [9092, 9092], why = "topics" },
      { to = "kafka", from = "control", protocol = "tcp", ports = [2181, 2181], why = "the list of shards" },
      { to = "kafka", from = "control", protocol = "tcp", ports = [7072, 7073], why = "metrics of Kafka and ZooKeeper" },
      { to = "kafka", from = "kafka", protocol = "tcp", ports = [9092, 9093], why = "between the brokers" },
      { to = "kafka", from = "kafka", protocol = "tcp", ports = [2888, 2888], why = "between the ZooKeeper servers" },
      { to = "kafka", from = "kafka", protocol = "tcp", ports = [3888, 3888], why = "elections of ZooKeeper" },

      { to = "media", from = "app", protocol = "tcp", ports = [7880, 7880], why = "rooms, made by Call" },
      { to = "media", from = "worker", protocol = "tcp", ports = [7880, 7881], why = "LiveKit: signals, and media over TCP" },
      { to = "media", from = "worker", protocol = "udp", ports = [7882, 7892], why = "LiveKit: media" },
      { to = "media", from = "worker", protocol = "tcp", ports = [3478, 3478], why = "coturn" },
      { to = "media", from = "worker", protocol = "udp", ports = [3478, 3478], why = "coturn" },
      { to = "media", from = "worker", protocol = "udp", ports = [20000, 59999], why = "relayed calls, from the side without a relay" },
      { to = "media", from = "media", protocol = "udp", ports = [7882, 7892], why = "relayed users in LiveKit's rooms" },
      { to = "media", from = "media", protocol = "udp", ports = [20000, 59999], why = "calls with a relay on both sides" },
      { to = "media", from = "control", protocol = "tcp", ports = [7880, 7880], why = "check that LiveKit answers" },
      { to = "media", from = "control", protocol = "tcp", ports = [6789, 6789], why = "metrics of LiveKit" },
      { to = "media", from = "control", protocol = "tcp", ports = [9641, 9641], why = "metrics of coturn" },

      { to = "worker", from = "control", protocol = "tcp", ports = [7070, 7070], why = "orders for the test users" },
      { to = "worker", from = "worker", protocol = "udp", ports = [1024, 65535], why = "direct calls between test users" },
      { to = "worker", from = "media", protocol = "udp", ports = [1024, 65535], why = "relayed calls" },

      { to = "postgres", from = "app", protocol = "tcp", ports = [5432, 5432], why = "queries" },
      { to = "postgres", from = "control", protocol = "tcp", ports = [5432, 5432], why = "logins, tables and monitoring" },
      { to = "redis", from = "app", protocol = "tcp", ports = [6379, 6379], why = "commands" },
      { to = "redis", from = "media", protocol = "tcp", ports = [6379, 6379], why = "how the LiveKit servers find each other" },
      { to = "redis", from = "control", protocol = "tcp", ports = [6379, 6379], why = "monitoring" },
    ],
  )
}

resource "aws_security_group" "all" {
  for_each    = toset(concat(local.machines, ["postgres", "redis"]))
  name        = "${local.project}-${each.key}"
  description = "Load test: ${each.key}"
  vpc_id      = aws_vpc.main.id
  tags        = { Name = "${local.project}-${each.key}" }
}

resource "aws_vpc_security_group_ingress_rule" "all" {
  for_each                     = { for r in local.rules : "${r.to}-from-${r.from}-${r.protocol}-${r.ports[0]}" => r }
  security_group_id            = aws_security_group.all[each.value.to].id
  referenced_security_group_id = aws_security_group.all[each.value.from].id
  ip_protocol                  = each.value.protocol
  from_port                    = each.value.ports[0]
  to_port                      = each.value.ports[1]
  description                  = each.value.why
}

resource "aws_vpc_security_group_ingress_rule" "ssh" {
  security_group_id = aws_security_group.all["control"].id
  cidr_ipv4         = var.operator_cidr
  ip_protocol       = "tcp"
  from_port         = 22
  to_port           = 22
  description       = "SSH for the operator"
}

resource "aws_vpc_security_group_egress_rule" "network" {
  for_each          = toset(local.machines)
  security_group_id = aws_security_group.all[each.key].id
  cidr_ipv4         = local.network
  ip_protocol       = "-1"
  description       = "Everything inside; the receiver decides"
}

resource "aws_vpc_security_group_egress_rule" "s3" {
  for_each          = toset(local.machines)
  security_group_id = aws_security_group.all[each.key].id
  prefix_list_id    = aws_vpc_endpoint.s3.prefix_list_id
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  description       = "S3: packages, images, files, evidence"
}
