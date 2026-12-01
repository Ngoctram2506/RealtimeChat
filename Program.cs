using System.Collections.Concurrent;
using RealtimeChat.Hubs;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSignalR();
builder.Services.AddRazorPages();

var app = builder.Build();

if (!app.Environment.IsDevelopment())
{
    app.UseExceptionHandler("/Error");
    app.UseHsts();
}

app.UseHttpsRedirection();
app.UseRouting();
app.UseAuthorization();

app.MapStaticAssets();
app.MapRazorPages()
   .WithStaticAssets();

var users = new ConcurrentDictionary<string, DemoUser>(StringComparer.OrdinalIgnoreCase);

// Seed tài khoản mẫu để test nhanh
var seedUsers = new[]
{
    new DemoUser("user-1", "Nguyễn Minh Anh", "anh@example.com", "123456", true),
    new DemoUser("user-2", "Trần Quốc Bảo", "bao@example.com", "123456", true),
    new DemoUser("user-3", "Lê Thu Hà", "ha@example.com", "123456", false)
};

foreach (var u in seedUsers)
{
    users.TryAdd(u.Email, u);
    ChatStore.UserNames[u.Id] = u.DisplayName;
}

// Tin nhắn mẫu giữa user-1 và user-2
var initialKey = ChatStore.GetConversationKey("user-1", "user-2");
ChatStore.PrivateMessages[initialKey] = new List<StoredMessage>
{
    new("msg-1", "user-2", "Trần Quốc Bảo", "user-1", "Chào bạn, kết nối SignalR đã thông chưa?", DateTime.UtcNow.AddMinutes(-3).ToString("O")),
    new("msg-2", "user-1", "Nguyễn Minh Anh", "user-2", "Thông rồi, đang test gửi nhận tin nhắn đây!", DateTime.UtcNow.AddMinutes(-2).ToString("O"))
};

app.MapPost("/api/auth/register", (RegisterRequest req) =>
{
    if (string.IsNullOrWhiteSpace(req.Email) || string.IsNullOrWhiteSpace(req.Password))
        return Results.BadRequest(new { message = "Email và mật khẩu không được để trống." });

    var emailKey = req.Email.Trim();
    if (users.ContainsKey(emailKey))
        return Results.BadRequest(new { message = "Email này đã được đăng ký." });

    var displayName = string.IsNullOrWhiteSpace(req.DisplayName) ? emailKey : req.DisplayName.Trim();
    var newUser = new DemoUser($"user-{Guid.NewGuid():N}", displayName, emailKey, req.Password, true);

    if (!users.TryAdd(emailKey, newUser))
        return Results.BadRequest(new { message = "Không thể tạo tài khoản." });

    ChatStore.UserNames[newUser.Id] = newUser.DisplayName;
    return Results.Ok(new { message = "Đăng ký thành công!" });
});

app.MapPost("/api/auth/login", (LoginRequest req) =>
{
    if (string.IsNullOrWhiteSpace(req.Email) || string.IsNullOrWhiteSpace(req.Password))
        return Results.BadRequest(new { message = "Vui lòng nhập đầy đủ email và mật khẩu." });

    if (!users.TryGetValue(req.Email.Trim(), out var user) || user.Password != req.Password)
        return Results.Unauthorized();

    ChatStore.UserNames[user.Id] = user.DisplayName;

    return Results.Ok(new
    {
        token = $"demo-token-{user.Id}",
        user = new
        {
            id = user.Id,
            email = user.Email,
            displayName = user.DisplayName
        }
    });
});

app.MapGet("/api/friends", (HttpRequest request) =>
{
    var authHeader = request.Headers.Authorization.ToString();
    var currentId = authHeader.StartsWith("Bearer demo-token-", StringComparison.OrdinalIgnoreCase)
        ? authHeader["Bearer demo-token-".Length..].Trim()
        : null;

    var list = users.Values
        .Where(u => u.Id != currentId)
        .Select(u => new
        {
            id = u.Id,
            displayName = u.DisplayName,
            isOnline = ChatStore.IsUserOnline(u.Id)
        });

    return Results.Ok(list);
});

app.MapGet("/api/messages/{friendId}", (string friendId, HttpRequest request) =>
{
    var authHeader = request.Headers.Authorization.ToString();
    var currentId = authHeader.StartsWith("Bearer demo-token-", StringComparison.OrdinalIgnoreCase)
        ? authHeader["Bearer demo-token-".Length..].Trim()
        : "user-1";

    var key = ChatStore.GetConversationKey(currentId, friendId);
    if (ChatStore.PrivateMessages.TryGetValue(key, out var history))
    {
        lock (history)
        {
            return Results.Ok(history.ToList());
        }
    }

    return Results.Ok(Array.Empty<StoredMessage>());
});

app.MapGet("/api/rooms", () =>
{
    var list = ChatStore.Rooms.Values
        .OrderBy(r => r.Name)
        .Select(r => new { id = r.Id, name = r.Name });

    return Results.Ok(list);
});

app.MapPost("/api/rooms", (CreateRoomRequest req) =>
{
    if (string.IsNullOrWhiteSpace(req.Name))
        return Results.BadRequest(new { message = "Tên phòng không được để trống." });

    var roomName = req.Name.Trim();
    var roomId = $"room-{Guid.NewGuid():N}"[..14];
    var room = new ChatRoomInfo(roomId, roomName);

    ChatStore.Rooms[roomId] = room;
    return Results.Ok(new { id = room.Id, name = room.Name });
});

app.MapHub<ChatHub>("/chatHub");
app.Run();

record RegisterRequest(string? DisplayName, string Email, string Password);
record LoginRequest(string Email, string Password);
record DemoUser(string Id, string DisplayName, string Email, string Password, bool IsOnline);
record CreateRoomRequest(string Name);