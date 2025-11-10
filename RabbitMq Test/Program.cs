using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

// Bağlantı Oluşturucu oluşturulur :p
// Opsiyonel port falanda verilebiliyor.
var factory = new ConnectionFactory() { 
    HostName = "localhost"
    //Port = 1234,
    //UserName = "",
    //Password = "",
};

// Bağlantı oluşturulur
using var connection = await factory.CreateConnectionAsync();

// Kanal Oluşturulur
using var channel = await connection.CreateChannelAsync();

// Kuyruk oluştur
// bu çalışınca sunucuda orders kuyruğu yoksa oluşuyor.
await channel.QueueDeclareAsync(
    queue: "orders",   // Kuyruk adını routingKey ile aynı yapıyoruz
    durable: false, // dayanıklılık (false ise ramde tutulur sunucu patlarsa patlar true ise diskte tutulur sunucu kapanıp açılsada yola devam eder)
    exclusive: false, // uygulama kapanınca kuyruk silinsin ?
    autoDelete: false, // kuyruk boş olsa bile silinsin ?
    arguments: null
);

await StartListening(channel);

while (true)
{
    Console.WriteLine("Mesaj çekmek için A'ya basınız :");
    ConsoleKeyInfo r = Console.ReadKey();
    if (r.KeyChar == 'a' || r.KeyChar == 'A')
        await SendMessage(channel);
}

static async Task SendMessage(IChannel channel)
{
    // ---------- GÖNDERİCİ ----------
    // Mesaj
    string message = "Yeni Sipariş #12345";
    var body = Encoding.UTF8.GetBytes(message);

    // BasicProperties tanımla (null da verebilirsin ama generic istiyor)
    var properties = new BasicProperties();

    // Publish et
    await channel.BasicPublishAsync<BasicProperties>(
        exchange: "",
        routingKey: "orders",
        mandatory: false,
        basicProperties: properties,
        body: body
    );

    Console.WriteLine("Gönderildi: " + message);
}

static async Task StartListening(IChannel channel)
{
    // ---------- ALICI ----------
    var consumer = new AsyncEventingBasicConsumer(channel);
    consumer.ReceivedAsync += async (model, ea) =>
    {
        var body = ea.Body.ToArray();
        var receivedMessage = Encoding.UTF8.GetString(body);
        Console.WriteLine($"[x] Alındı: {receivedMessage}");

        // Örneğin burada mesajı işle
        await Task.Delay(500); // sahte işlem süresi
        Console.WriteLine("✅ İşlem tamamlandı\n");
    };

    // Kuyruğu dinlemeye başla
    await channel.BasicConsumeAsync(
        queue: "orders",
        autoAck: true,
        consumer: consumer
    );

    Console.WriteLine("Dinleniyor...");
}