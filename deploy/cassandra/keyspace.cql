-- The tables come from the migrations of the Chat service.
CREATE KEYSPACE IF NOT EXISTS chat
  WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1};
