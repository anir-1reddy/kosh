# Kosh Web

Responsive React, Vite, and Tailwind frontend for the Kosh wallet.

Run npm install, then npm run dev.

Set `VITE_API_BASE_URL` to the gateway origin when the app and gateway use different origins. The gateway should allow the web app origin for browser requests.

The screens cover wallet overview, account creation, transfers, incoming and outgoing payment requests, merchant QR display and scanning, paginated history, and cluster monitoring. Wallet access currently uses an account ID saved in browser local storage. JWT login and gateway cluster administration are not available in the backend yet, so the app labels those limitations directly.
