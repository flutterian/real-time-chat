import { DurableObject } from "cloudflare:workers";

// ----------------------------------------------------
// [방] Durable Object 클래스 정의 (WebSockets + SQLite + Alarms)
// ----------------------------------------------------
export class ChatDO extends DurableObject {
	constructor(ctx: DurableObjectState, env: any) {
		super(ctx, env);

		// 1. [금고 준비] 보낸 사람 ID(sender_id)가 포함된 안전한 SQLite 테이블 스키마 생성
		(this.ctx.storage as any).sql.exec(`
      CREATE TABLE IF NOT EXISTS messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        sender_id TEXT NOT NULL,
        text TEXT NOT NULL,
        timestamp INTEGER NOT NULL
      )
    `);

		// 2. [최초 알람 예약]
		this.ensureAlarm();
	}

	private async ensureAlarm() {
		const currentAlarm = await this.ctx.storage.getAlarm();
		if (currentAlarm === null) {
			await this.ctx.storage.setAlarm(Date.now() + 60000);
		}
	}

	// A. [웹소켓 개통 & 과거 내역 전송] Fetch 핸들러
	async fetch(request: Request): Promise<Response> {
		const url = new URL(request.url);

		if (request.headers.get("Upgrade") === "websocket") {
			const pair = new WebSocketPair();
			const [client, server] = Object.values(pair);

			await this.ctx.acceptWebSocket(server);

			// 과거 내역 조회 (보낸 사람 ID 포함)
			const cursor = (this.ctx.storage as any).sql.exec(
				"SELECT sender_id, text, timestamp FROM messages ORDER BY id ASC"
			);
			const rows = [...cursor];

			if (rows.length > 0) {
				server.send(JSON.stringify({
					type: "history",
					data: rows.map(r => ({
						senderId: r.sender_id,
						text: r.text,
						timestamp: r.timestamp
					}))
				}));
			}

			return new Response(null, {
				status: 101,
				webSocket: client
			});
		}

		return new Response("WebSocket connection only", { status: 400 });
	}

	// B. [메시지 수신 & 브로드캐스트] WebSocket 이벤트 핸들러 (안전한 JSON 파싱 적용)
	async webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): Promise<void> {
		const messageStr = typeof message === "string" ? message : new TextDecoder().decode(message);
		const now = Date.now();

		let senderId = "UNKNOWN";
		let text = messageStr;

		// 클라이언트가 보낸 JSON 데이터(senderId, text)를 안전하게 해독합니다.
		try {
			const data = JSON.parse(messageStr);
			if (data && data.senderId && data.text) {
				senderId = data.senderId;
				text = data.text;
			}
		} catch (e) {
			// 일반 텍스트가 인입될 경우(예: wscat 테스트)를 위한 폴백 방어 코드
		}

		// SQLite 저장
		(this.ctx.storage as any).sql.exec(
			"INSERT INTO messages (sender_id, text, timestamp) VALUES (?, ?, ?)",
			senderId, text, now
		);

		// 브로드캐스트
		const sockets = this.ctx.getWebSockets();
		for (const socket of sockets) {
			socket.send(JSON.stringify({
				type: "message",
				senderId: senderId,
				text: text,
				timestamp: now
			}));
		}
	}

	// C. [자동 청소기] 60초 주기 Alarm 핸들러
	async alarm(): Promise<void> {
		const now = Date.now();
		const fiveMinutesAgo = now - (5 * 60 * 1000);

		// 5분이 지난 데이터 삭제
		(this.ctx.storage as any).sql.exec(
			"DELETE FROM messages WHERE timestamp < ?",
			fiveMinutesAgo
		);

		// 공지 전송
		const sockets = this.ctx.getWebSockets();
		for (const socket of sockets) {
			socket.send(JSON.stringify({
				type: "system",
				text: "🧹 알림: 5분이 지난 오래된 대화 내역이 SQLite 디스크에서 청소되었습니다."
			}));
		}

		await this.ctx.storage.setAlarm(Date.now() + 60000);
	}
}

// ----------------------------------------------------
// [문지기] 메인 Worker 진입점 (접속 UI 제공 및 포워딩)
// ----------------------------------------------------
export interface Env {
	CHAT_DO: DurableObjectNamespace<ChatDO>;
}

export default {
	async fetch(request: Request, env: Env): Promise<Response> {
		const url = new URL(request.url);

		if (request.headers.get("Upgrade") === "websocket") {
			const doId = env.CHAT_DO.idFromName("global-chat");
			const stub = env.CHAT_DO.get(doId);
			return await stub.fetch(request);
		}

		if (url.pathname === "/favicon.ico") {
			return new Response(null, { status: 404 });
		}

		if (url.pathname === "/") {
			return new Response(getHTMLPage(request.url), {
				headers: { "Content-Type": "text/html; charset=utf-8" }
			});
		}

		return new Response("Not Found", { status: 404 });
	}
};

// ----------------------------------------------------
// 🎨 [세션 스토리지 탑재] 깔끔한 실시간 HTML/Tailwind CSS 템플릿
// ----------------------------------------------------
function getHTMLPage(requestUrl: string): string {
	const wsUrl = requestUrl.replace(/^http/, "ws");
	return `
<!DOCTYPE html>
<html lang="ko">
<head>
  <meta charset="UTF-8">
  <title>DO 실시간 청소 채팅방 🧹</title>
  <script src="https://cdn.tailwindcss.com"></script>
</head>
<body class="bg-gray-100 min-h-screen flex flex-col justify-between font-sans">
  <header class="bg-indigo-600 text-white py-4 px-6 shadow-md flex justify-between items-center">
    <div class="flex flex-col">
      <h1 class="text-lg font-bold flex items-center gap-1.5">Cloudflare DO 실시간 채팅방 🧹</h1>
      <span id="my-identity" class="text-[11px] text-indigo-200 font-mono mt-0.5">내 식별 번호 로딩 중...</span>
    </div>
    <span class="text-xs bg-indigo-500 py-1 px-2.5 rounded-full font-medium">5분 뒤 자동 영구 증발 스토리지</span>
  </header>

  <!-- 채팅 본문 영역 -->
  <main class="flex-1 max-w-4xl w-full mx-auto p-4 flex flex-col justify-between overflow-hidden">
    <div id="chat-box" class="flex-1 bg-white p-6 rounded-xl shadow-inner border border-gray-200 overflow-y-auto space-y-4 min-h-[450px] max-h-[600px] flex flex-col">
      <div class="text-center text-xs text-gray-400 my-2">채팅방 개통 성공. 이 방에 입력하는 내용은 5분간만 저장 및 동기화됩니다.</div>
    </div>

    <!-- 메시지 전송 영역 -->
    <div class="mt-4 flex gap-2">
      <input id="message-input" type="text" placeholder="메시지를 입력한 뒤 엔터 또는 전송을 누르세요..." class="flex-1 px-4 py-3 border border-gray-300 rounded-xl shadow-sm focus:ring-2 focus:ring-indigo-500 focus:outline-none text-sm" />
      <button id="send-btn" class="bg-indigo-600 hover:bg-indigo-700 text-white font-semibold px-6 py-3 rounded-xl transition duration-150 shadow-md text-sm">보내기</button>
    </div>
  </main>

  <footer class="text-center text-xs text-gray-400 py-3 border-t border-gray-200 bg-white">
    Cloudflare Workers &amp; Durable Objects - Course Challenge 2 완료
  </footer>

  <script>
    const chatBox = document.getElementById('chat-box');
    const msgInput = document.getElementById('message-input');
    const sendBtn = document.getElementById('send-btn');
    const identitySpan = document.getElementById('my-identity');

    // 🌟 [세션 스토리지 핵심 가동]
    // 탭을 끄면 완전히 휘발되고, 새로고침 시에는 영리하게 유지되는 닉네임 서랍장입니다.
    let myId = sessionStorage.getItem('chat_user_id');
    if (!myId) {
      myId = 'USER_' + Math.random().toString(36).substring(2, 6).toUpperCase();
      sessionStorage.setItem('chat_user_id', myId);
    }
    identitySpan.innerText = '내 고유 ID: ' + myId + ' (브라우저를 끄면 자동 폐기)';

    const socket = new WebSocket('${wsUrl}');

    const appendMessage = (text, senderId, isSystem = false, time = null) => {
      const msgContainer = document.createElement('div');

      if (isSystem) {
        msgContainer.className = 'bg-yellow-50 border-l-4 border-yellow-400 p-3 text-xs text-yellow-700 rounded-r-lg font-medium my-2 w-full';
        msgContainer.innerText = text;
      } else {
        const isMe = (senderId === myId);
        const timeStr = time ? new Date(time).toLocaleTimeString('ko-KR', { hour: '2-digit', minute: '2-digit', second: '2-digit' }) : '';

        msgContainer.className = 'flex flex-col max-w-[70%] ' + (isMe ? 'self-end items-end' : 'self-start items-start') + ' my-1';

        // 1. 머리 위 이름표 요소 생성
        const nameplate = document.createElement('span');
        nameplate.className = 'text-[10px] font-bold px-1.5 mb-0.5 ' + (isMe ? 'text-indigo-600' : 'text-gray-500');
        nameplate.innerText = isMe ? '나 (' + senderId + ')' : senderId;

        // 2. 실제 대화내용 말풍선 생성
        const bubble = document.createElement('div');
        bubble.className = isMe
          ? 'bg-indigo-600 text-white rounded-2xl rounded-tr-none px-4 py-2.5 shadow-sm text-sm'
          : 'bg-white text-gray-800 border border-gray-200 rounded-2xl rounded-tl-none px-4 py-2.5 shadow-sm text-sm';

        bubble.innerHTML = '<div class="break-words">' + text + '</div><div class="text-[9px] ' + (isMe ? 'text-indigo-200' : 'text-gray-400') + ' text-right mt-1">' + timeStr + '</div>';

        msgContainer.appendChild(nameplate);
        msgContainer.appendChild(bubble);
      }
      chatBox.appendChild(msgContainer);
      chatBox.scrollTop = chatBox.scrollHeight;
    };

    socket.onmessage = (event) => {
      const payload = JSON.parse(event.data);

      if (payload.type === 'history') {
        payload.data.forEach(msg => {
          appendMessage(msg.text, msg.senderId, false, msg.timestamp);
        });
      } else if (payload.type === 'message') {
        appendMessage(payload.text, payload.senderId, false, payload.timestamp);
      } else if (payload.type === 'system') {
        appendMessage(payload.text, null, true);
        setTimeout(() => location.reload(), 1500);
      }
    };

    const sendMessage = () => {
      const text = msgInput.value.trim();
      if (!text) return;

      // 🌟 [개선] 평범한 텍스트 대신 내 세션 ID 정보를 동봉해 발송합니다!
      const payload = {
        senderId: myId,
        text: text
      };
      socket.send(JSON.stringify(payload));
      msgInput.value = '';
    };

    sendBtn.addEventListener('click', sendMessage);
    msgInput.addEventListener('keypress', (e) => {
      if (e.key === 'Enter') sendMessage();
    });
  </script>
</body>
</html>
  `;
}