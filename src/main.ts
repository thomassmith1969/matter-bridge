import { Endpoint, ServerNode } from "@matter/main";
import { OnOffLightDevice } from "@matter/main/devices/on-off-light";
import http from 'http';
import fs from 'fs';
import path from 'path';
import { handleAPICall, CommissioningServer } from "./api.js";

async function startStaticServer(dir: string, port: number = 8080, commisioningServer: CommissioningServer) {
		const server = http.createServer((req, res) => {
			console.log('Handling request');
			try {
				const url = (req.url || '/') ;
				let filePath: string;
				if (url === '/' || url === '') {
					filePath = path.join(dir, 'index.html');
				} else {
					// strip leading slashes and normalize
					const rel = url.replace(/^\/+/, '');
					filePath = path.join(dir, rel);
				}
				if (handleAPICall(req,res,commisioningServer)) return;

				// If the path is a directory, try to serve index.html inside it
				if (fs.existsSync(filePath) && fs.statSync(filePath).isDirectory()) {
					filePath = path.join(filePath, 'index.html');
				}
				if (!filePath.startsWith(dir)) { res.writeHead(403); res.end('Forbidden'); return; }
				if (!fs.existsSync(filePath) || fs.statSync(filePath).isDirectory()) {
					res.writeHead(404); res.end('Not found'); return;
				}
			const ext = path.extname(filePath).toLowerCase();
			const map: Record<string,string> = { '.html':'text/html', '.js':'application/javascript', '.css':'text/css', '.json':'application/json', '.jsx':'application/javascript' };
			res.writeHead(200, { 'Content-Type': map[ext] || 'application/octet-stream' });
			fs.createReadStream(filePath).pipe(res);
		} catch (e) {
			try { res.writeHead(500); res.end(String(e)); } catch(_) {}
		}
	});
	return new Promise<http.Server>((resolve) => {
		server.listen(port, () => {
			console.log(`Static UI server listening on http://localhost:${port}`);
			resolve(server);
		});
	});
}



export async function main() {
	const commissioningServer = new CommissioningServer();
		//` Create the "node".  In Matter a "node" is a standalone device
	// Start a lightweight static server to serve the admin UI from `public/`
	const publicDir = path.resolve(process.cwd(), 'public');
	// Do NOT auto-register devices on startup. Device registration must come from devices
	// themselves or via the Admin UI (/api/register). For development, set SAMPLE_DEVICE=1
	// to create a sample OnOffLight device.
	if (process.env.SAMPLE_DEVICE) {
		const myLight = commissioningServer.addDevice(OnOffLightDevice);
		(await myLight).start();
	} else {
		console.log('No sample device created. Use /api/register or set SAMPLE_DEVICE=1 to create one.');
	}

	// Provide bridge commissioning info (QR/manual pairing code) for the Admin UI
	try {
		const bridgeInfo = {
			qr: 'MATTER:V1;XX:YYYY;D:3840;P:12345678;CM:0',
			manual: { discriminator: 3840, passcode: 12345678 },
			info: { vendor: 'matter-bridge', model: 'dev-bridge' }
		};
		commissioningServer.setBridgeInfo(bridgeInfo);
	} catch (e) { console.error('failed to set bridge commissioning info', e); }
	try { 
		await startStaticServer(publicDir, process.env.UI_PORT?Number(process.env.UI_PORT ):undefined, commissioningServer) ;
	}
	catch (e) { console.error('failed to start static UI server', e); }
}

// Start the app when this file is executed
main().catch(err => { console.error(err); process.exit(1); });
