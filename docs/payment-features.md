# Payment features

The gateway supports the following routes. Amounts are integer paise.

| Route | Input |
| --- | --- |
| POST /requests | JSON with requester_account_id, payer_account_id, amount_paise. Supply an Idempotency-Key header. |
| GET /requests | Query account_id and direction=incoming or direction=outgoing. |
| POST /requests/{id}/approve | Uses the request ID as the transfer idempotency key. |
| POST /requests/{id}/decline | Declines a pending request. |
| POST /merchants | JSON with merchant_id, account_id and name. Supply an Idempotency-Key header. A missing merchant account is created with zero balance. |
| GET /merchants/{id}/qr | Returns a Kosh payload string. Optionally supply amount_paise. |
| POST /merchants/{id}/pay | JSON with payer_account_id and amount_paise. Supply an Idempotency-Key header. |
| GET /transactions | Query account_id, optional limit (1–100), and the next_cursor from the previous response as cursor. |

A merchant record points to a merchant account. Its ID and account ID can differ. The QR route returns the data to encode; the frontend can render the QR image with a library.

Request approval first reserves the request for approval, then calls the normal transfer path. If a transfer call fails without a definitive result, retry approval with the same request ID to resume it. A pending request can be declined. Completed approvals and declines can be retried.
