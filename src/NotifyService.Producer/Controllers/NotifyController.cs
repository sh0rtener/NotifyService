using Microsoft.AspNetCore.Mvc;

namespace NotifyService.Producer.Controllers;

[ApiController]
[Route("api/notify")]
public sealed class NotifyController(IKafkaProducer kafkaProducer) : ControllerBase
{
    [HttpPost("send")]
    public async Task<IActionResult> SendAsync(NotifyRequest request, CancellationToken cancellationToken)
    {
        await kafkaProducer.ProduceAsync("notifies", request, cancellationToken);
        return Accepted();
    }
}