// The frames and answers of the WebSocket and HTTP contracts (docs/contracts).

export type ChatKind = 'direct' | 'group';
/** In a direct chat, id is the other person. */
export interface ChatRef { kind: ChatKind; id: string }
export interface Position { saved_at_ms: number; message_id: string }

export type FileKind = 'photo' | 'video' | 'voice' | 'document';
export interface MediaContent {
  file_id: string; kind: FileKind; key: string; sha256: string; size_bytes: number; mime_type: string; file_name: string;
  preview: string; width: number; height: number; duration_ms: number; caption: string;
}
export interface GifContent { giphy_id: string; url: string; width: number; height: number }
export interface Reply { message_id: string; sender_id: string; snippet: string }
export interface DeleteContent { target_id: string; target_sender_id?: string; target_saved_at_ms?: number; by_admin?: boolean }

/** Exactly one of the first six is set. */
export interface Content {
  text?: { text: string };
  media?: MediaContent;
  gif?: GifContent;
  edit?: { target_id: string; text: string; mentions?: string[] };
  delete?: DeleteContent;
  reaction?: { target_id: string; emoji: string };
  reply_to?: Reply;
  mentions?: string[];
  forwarded?: boolean;
}

export interface LogMessage {
  message_id: string; chat: ChatRef; sender_id: string; sender_device_id: string; prev_id?: string | null;
  saved_at_ms: number; content?: Content | null;
}
export interface Receipt { chat: ChatRef; from_user_id: string; kind: 'delivered' | 'read'; up_to: Position }
export interface ReadUpTo { sender_id: string; up_to: Position }
export interface GroupChange {
  created?: { name: string; member_ids: string[] };
  members_added?: { user_ids: string[] };
  members_removed?: { user_ids: string[]; left: boolean };
  role_changed?: { user_id: string; role: Role };
  info_changed?: { name: string; description: string };
  policy_changed?: Partial<Policies>;
}
export interface GroupEvent { group_id: string; version: number; actor_id: string; change: GroupChange }
export interface MissedCall { call_id: string; chat: ChatRef; caller_id: string; video: boolean; started_at_ms: number }

export interface Entry {
  seq: number; entry_id: string; own?: boolean;
  message?: LogMessage | null;
  receipts?: Receipt[] | null;
  read_sync?: { chat: ChatRef; read: ReadUpTo[] } | null;
  chat_deleted?: { chat: ChatRef; up_to_ms: number } | null;
  group_event?: GroupEvent | null;
  account_changed?: { area: 'profile' | 'blocks' | 'devices' } | null;
  missed_call?: MissedCall | null;
  chat_settings?: { chat: ChatRef; muted_until_ms: number } | null;
}

export interface Frame { type: string; id?: string; data?: any }

export interface Profile { user_id: string; display_name: string; about: string; avatar_file_id: string | null }
export interface Me extends Profile { phone: string }
export type Role = 'member' | 'admin';
export type Policy = 'all' | 'admins';
export interface Policies { send_policy: Policy; edit_info_policy: Policy; add_members_policy: Policy }
export interface GroupInfo extends Policies {
  group_id: string; name: string; description: string; version: number; member_count: number; created_at_ms: number;
}
export interface Member { user_id: string; role: Role }
export interface LinkedDevice { device_id: string; kind: 'phone' | 'web'; name: string; linked_at_ms: number; last_active_at_ms: number; current: boolean }

export interface SessionAnswer {
  state?: 'waiting' | 'approved';
  user_id: string; device_id: string; access_token: string; access_expires_at_ms: number;
  new_user: boolean; old_phone: boolean; refresh_token?: string;
}

export interface IceServer { urls: string[]; username: string; credential: string }
export interface CallAccess {
  ice?: { servers: IceServer[]; expires_at_ms: number } | null;
  livekit?: { url: string; token: string } | null;
}
export type CallStop = 'answered_elsewhere' | 'declined' | 'busy' | 'no_answer' | 'cancelled' | 'ended';

export interface TransferInfo {
  transfer_id: string; state: string; total: number | null;
  parts: { part: number; state: string; size_bytes: number }[];
  qr?: string; expires_at_ms?: number;
}
