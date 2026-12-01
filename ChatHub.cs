using System.Collections.Concurrent;
using Microsoft.AspNetCore.SignalR;

namespace RealtimeChat.Hubs;

public record ChatRoomInfo(string Id, string Name);

public record StoredMessage(
    string Id,
    string SenderId,
    string SenderName,
    string ReceiverId,
    string Content,
    string SentAt,
    string? RoomId = null
);

public static class ChatStore
{
    public static readonly ConcurrentDictionary<string, List<StoredMessage>> PrivateMessages = new();
    public static readonly ConcurrentDictionary<string, ChatRoomInfo> Rooms = new(StringComparer.OrdinalIgnoreCase);
    public static readonly ConcurrentDictionary<string, List<StoredMessage>> RoomMessages = new();
    public static readonly ConcurrentDictionary<string, ConcurrentDictionary<string, byte>> OnlineConnections = new(StringComparer.OrdinalIgnoreCase);

    public static readonly Dictionary<string, string> UserNames = new(StringComparer.OrdinalIgnoreCase)
    {
        ["user-1"] = "Nguyễn Minh Anh",
        ["user-2"] = "Trần Quốc Bảo",
        ["user-3"] = "Lê Thu Hà"
    };

    static ChatStore()
    {
        Rooms.TryAdd("room-general", new ChatRoomInfo("room-general", "Phòng chung"));
        Rooms.TryAdd("room-dev", new ChatRoomInfo("room-dev", "Thảo luận đồ án"));
    }

    public static bool IsUserOnline(string userId)
    {
        return OnlineConnections.TryGetValue(userId, out var conns) && !conns.IsEmpty;
    }

    public static string GetConversationKey(string a, string b)
    {
        var pair = new[] { a, b }.OrderBy(x => x, StringComparer.OrdinalIgnoreCase).ToArray();
        return $"{pair[0]}__{pair[1]}";
    }

    public static string ResolveUserName(string userId)
    {
        if (UserNames.TryGetValue(userId, out var name))
        {
            return name;
        }

        return userId;
    }

    public static void SavePrivateMessage(StoredMessage msg)
    {
        var key = GetConversationKey(msg.SenderId, msg.ReceiverId);
        var list = PrivateMessages.GetOrAdd(key, _ => new List<StoredMessage>());
        lock (list)
        {
            list.Add(msg);
        }
    }

    public static void SaveRoomMessage(string roomId, StoredMessage msg)
    {
        var list = RoomMessages.GetOrAdd(roomId, _ => new List<StoredMessage>());
        lock (list)
        {
            list.Add(msg);
        }
    }
}

public class ChatHub : Hub
{
    private string GetCurrentUserId()
    {
        var token = Context.GetHttpContext()?.Request.Query["access_token"].ToString() ?? "";
        if (token.StartsWith("demo-token-", StringComparison.OrdinalIgnoreCase))
        {
            token = token["demo-token-".Length..];
        }

        return string.IsNullOrWhiteSpace(token) ? "user-1" : token.Trim();
    }

    public override async Task OnConnectedAsync()
    {
        var userId = GetCurrentUserId();
        var conns = ChatStore.OnlineConnections.GetOrAdd(
            userId,
            _ => new ConcurrentDictionary<string, byte>()
        );
        conns[Context.ConnectionId] = 1;

        await Clients.All.SendAsync("UserPresenceChanged", userId, true);
        await base.OnConnectedAsync();
    }

    public override async Task OnDisconnectedAsync(Exception? exception)
    {
        var userId = GetCurrentUserId();
        var isStillOnline = false;

        if (ChatStore.OnlineConnections.TryGetValue(userId, out var conns))
        {
            conns.TryRemove(Context.ConnectionId, out _);
            isStillOnline = !conns.IsEmpty;
            if (!isStillOnline)
            {
                ChatStore.OnlineConnections.TryRemove(userId, out _);
            }
        }

        await Clients.All.SendAsync("UserPresenceChanged", userId, isStillOnline);
        await base.OnDisconnectedAsync(exception);
    }

    public async Task SendPrivateMessage(string receiverId, string content)
    {
        var senderId = GetCurrentUserId();
        var senderName = ChatStore.ResolveUserName(senderId);

        var message = new StoredMessage(
            Guid.NewGuid().ToString("N"),
            senderId,
            senderName,
            receiverId,
            content,
            DateTime.UtcNow.ToString("O")
        );

        ChatStore.SavePrivateMessage(message);
        await Clients.All.SendAsync("ReceivePrivateMessage", message);
    }

    public async Task JoinRoom(string roomId)
    {
        if (string.IsNullOrWhiteSpace(roomId))
        {
            return;
        }

        await Groups.AddToGroupAsync(Context.ConnectionId, roomId);

        if (ChatStore.RoomMessages.TryGetValue(roomId, out var history))
        {
            List<StoredMessage> snapshot;
            lock (history)
            {
                snapshot = history.ToList();
            }

            await Clients.Caller.SendAsync("RoomHistory", roomId, snapshot);
        }
    }

    public async Task LeaveRoom(string roomId)
    {
        if (string.IsNullOrWhiteSpace(roomId))
        {
            return;
        }

        await Groups.RemoveFromGroupAsync(Context.ConnectionId, roomId);
    }

    public async Task SendRoomMessage(string roomId, string content)
    {
        if (string.IsNullOrWhiteSpace(roomId) || string.IsNullOrWhiteSpace(content))
        {
            return;
        }

        if (!ChatStore.Rooms.ContainsKey(roomId))
        {
            return;
        }

        var senderId = GetCurrentUserId();
        var senderName = ChatStore.ResolveUserName(senderId);

        var message = new StoredMessage(
            Guid.NewGuid().ToString("N"),
            senderId,
            senderName,
            roomId,
            content,
            DateTime.UtcNow.ToString("O"),
            roomId
        );

        ChatStore.SaveRoomMessage(roomId, message);
        await Clients.Group(roomId).SendAsync("ReceiveRoomMessage", message);
    }
}