////////////////////////////////////////////////////////////////////////////////
//
//  Licensed to the Apache Software Foundation (ASF) under one or more
//  contributor license agreements.  See the NOTICE file distributed with
//  this work for additional information regarding copyright ownership.
//  The ASF licenses this file to You under the Apache License, Version 2.0
//  (the "License"); you may not use this file except in compliance with
//  the License.  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
//
////////////////////////////////////////////////////////////////////////////////

package mx.messaging.channels
{

import org.apache.royale.events.Event;
import org.apache.royale.net.remoting.amf.AMFBinaryData;
import org.apache.royale.net.remoting.amf.ActionMessageCodec;
import org.apache.royale.net.remoting.messages.ActionMessage;
import org.apache.royale.net.remoting.messages.MessageBody;

import mx.core.mx_internal;
import mx.logging.Log;
import mx.messaging.Channel;
import mx.messaging.MessageAgent;
import mx.messaging.MessageResponder;
import mx.messaging.RoyaleClient;
import mx.messaging.config.ConfigMap;
import mx.messaging.config.ServerConfig;
import mx.messaging.events.ChannelFaultEvent;
import mx.messaging.events.MessageEvent;
import mx.messaging.messages.AbstractMessage;
import mx.messaging.messages.CommandMessage;
import mx.messaging.messages.ErrorMessage;
import mx.messaging.messages.IMessage;
import mx.messaging.messages.ISmallMessage;
import mx.messaging.messages.MessagePerformanceInfo;
import mx.messaging.messages.MessagePerformanceUtils;

use namespace mx_internal;

/**
 *  The WebSocketAMFChannel sends AMF messages over a WebSocket, to a BlazeDS
 *  <code>flex.messaging.endpoints.WebSocketAMFEndpoint</code>, and receives the
 *  messages the server pushes to its Consumers the moment they are sent, without
 *  polling.
 *
 *  <p>Each WebSocket message is one AMF packet, the same bytes an AMFChannel posts
 *  over HTTP. The server answers several requests at once, so their responses
 *  can arrive in any order; the channel matches them to their requests. The
 *  protocol is described in the server's
 *  <code>flex.messaging.endpoints.websocket</code> package.</p>
 *
 *  <p>The socket shares the HTTP session (and its login) of the page. Before
 *  connecting, the channel sends a session request (a GET to the endpoint's URL
 *  with the query parameter <code>session</code>), which gives the page a session
 *  if it has none yet.</p>
 *
 *  <p>When the connection drops, the channel disconnects, faulting the messages
 *  still waiting for a response, and the ChannelSet reconnects as it does for
 *  other channels. Messages pushed meanwhile wait on the server and arrive after
 *  reconnecting. <code>closeCode</code> and <code>closeReason</code> tell why the
 *  connection closed: after code 1013 (the client fell too far behind), pushed
 *  messages were lost, so the application should refresh what it shows.</p>
 *
 *  <p>Configure it in services-config.xml like other channels:</p>
 *  <pre>
 *  &lt;channel-definition id="websocket-amf" class="mx.messaging.channels.WebSocketAMFChannel"&gt;
 *      &lt;endpoint url="ws://{server.name}:{server.port}/{context.root}/messagebroker/websocketamf"
 *          class="flex.messaging.endpoints.WebSocketAMFEndpoint"/&gt;
 *  &lt;/channel-definition&gt;
 *  </pre>
 *
 *  @langversion 3.0
 *  @playerversion Flash 9
 *  @playerversion AIR 1.1
 *  @productversion Royale 1.0.0
 */
public class WebSocketAMFChannel extends Channel
{
    //--------------------------------------------------------------------------
    //
    // Class constants
    //
    //--------------------------------------------------------------------------

    /**
     *  The target URI of the bodies that carry pushed messages.
     */
    public static const PUSH_TARGET_URI:String = "/onPush";

    /**
     *  The close code after the server ended the client's session.
     */
    public static const CLOSE_NORMAL:int = 1000;

    /**
     *  The close code for a refused connection: no HTTP session, or an origin
     *  the server doesn't allow.
     */
    public static const CLOSE_POLICY_VIOLATION:int = 1008;

    /**
     *  The close code after the client fell too far behind; pushed messages were lost.
     */
    public static const CLOSE_TRY_AGAIN_LATER:int = 1013;

    /**
     *  @private
     *  WebSocket.readyState values (the WebSocket typedef lacks its constants).
     */
    private static const SOCKET_CONNECTING:int = 0;

    /**
     *  @private
     */
    private static const SOCKET_OPEN:int = 1;

    //--------------------------------------------------------------------------
    //
    // Constructor
    //
    //--------------------------------------------------------------------------

    /**
     *  Creates a new WebSocketAMFChannel instance.
     *
     *  @param id The id of this Channel.
     *
     *  @param uri The uri for this Channel.
     *
     *  @langversion 3.0
     *  @playerversion Flash 9
     *  @playerversion AIR 1.1
     *  @productversion Royale 1.0.0
     */
    public function WebSocketAMFChannel(id:String = null, uri:String = null)
    {
        super(id, uri);
    }

    //--------------------------------------------------------------------------
    //
    // Variables
    //
    //--------------------------------------------------------------------------

    /**
     *  @private
     */
    private var socket:WebSocket;

    /**
     *  @private
     *  The request whose session the socket will share, sent before it opens.
     */
    private var sessionRequest:XMLHttpRequest;

    /**
     *  @private
     *  The handlers waiting for responses, by the response URI of their request
     *  ({result:Function, status:Function}).
     */
    private var pending:Object = {};

    /**
     *  @private
     *  Numbers the requests, for their response URIs.
     */
    private var requestNumber:int = 0;

    /**
     *  @private
     *  Whether the server ended the client's session, so the channel shouldn't reconnect.
     */
    private var serverDisconnected:Boolean;

    //--------------------------------------------------------------------------
    //
    // Properties
    //
    //--------------------------------------------------------------------------

    //----------------------------------
    //  closeCode
    //----------------------------------

    private var _closeCode:int;

    /**
     *  The WebSocket close code of the last connection, once it closed: 1000 when the
     *  server ended the session, 1001 when the server stopped, 1008 when it refused
     *  the connection, 1013 when the client fell too far behind (pushed messages were
     *  lost), 1006 when the connection dropped.
     *
     *  @langversion 3.0
     *  @playerversion Flash 9
     *  @playerversion AIR 1.1
     *  @productversion Royale 1.0.0
     */
    public function get closeCode():int
    {
        return _closeCode;
    }

    //----------------------------------
    //  closeReason
    //----------------------------------

    private var _closeReason:String;

    /**
     *  The reason the server gave when the last connection closed, if any.
     *
     *  @langversion 3.0
     *  @playerversion Flash 9
     *  @playerversion AIR 1.1
     *  @productversion Royale 1.0.0
     */
    public function get closeReason():String
    {
        return _closeReason;
    }

    //----------------------------------
    //  protocol
    //----------------------------------

    /**
     *  Returns the protocol for this channel (ws).
     *
     *  @langversion 3.0
     *  @playerversion Flash 9
     *  @playerversion AIR 1.1
     *  @productversion Royale 1.0.0
     */
    override public function get protocol():String
    {
        return "ws";
    }

    //----------------------------------
    //  realtime
    //----------------------------------

    /**
     *  @private
     *  The server pushes messages the moment they are sent.
     */
    override mx_internal function get realtime():Boolean
    {
        return true;
    }

    //--------------------------------------------------------------------------
    //
    // Overridden Protected Methods
    //
    //--------------------------------------------------------------------------

    /**
     *  @private
     */
    override protected function getMessageResponder(agent:MessageAgent, message:IMessage):MessageResponder
    {
        return new AMFMessageResponder(agent, message, this);
    }

    /**
     *  @private
     *  Makes sure the page has a session, then opens the socket and pings the
     *  server through it, as an AMFChannel does over HTTP.
     */
    override protected function internalConnect():void
    {
        shutdownSocket();
        serverDisconnected = false;
        _closeCode = 0;
        _closeReason = null;

        var request:XMLHttpRequest = new XMLHttpRequest();
        sessionRequest = request;
        request.open("GET", sessionURL + (sessionURL.indexOf("?") == -1 ? "?" : "&") + "session", true);
        request.withCredentials = true;
        request.addEventListener("loadend", function(event:Object):void
        {
            // The session cookie came with the answer (204 No Content). If the request failed,
            // opening the socket fails too, and reports why.
            if (sessionRequest == request)
            {
                sessionRequest = null;
                openSocket();
            }
        });
        request.send();
    }

    /**
     *  @private
     */
    override protected function internalDisconnect(rejected:Boolean = false):void
    {
        // Tell the server the client is leaving, unless it is gone already.
        if (!rejected && !shouldBeConnected && socket != null && socket.readyState == SOCKET_OPEN)
        {
            var msg:CommandMessage = new CommandMessage();
            msg.operation = CommandMessage.DISCONNECT_OPERATION;
            setRoyaleClientIdOnMessage(msg);
            sendPacket(msg, null);
        }

        shutdownSocket();
        disconnectSuccess(rejected);
    }

    /**
     *  @private
     */
    override protected function internalSend(msgResp:MessageResponder):void
    {
        // Set the global RoyaleClient Id.
        setRoyaleClientIdOnMessage(msgResp.message);

        // If MPI is enabled initialize MPI object and stamp it with client send time
        if (mpiEnabled)
        {
            var mpii:MessagePerformanceInfo = new MessagePerformanceInfo();
            if (recordMessageTimes)
                mpii.sendTime = new Date().getTime();

            msgResp.message.headers[MessagePerformanceUtils.MPI_HEADER_IN] = mpii;
        }

        var message:IMessage = msgResp.message;

        // Send the small form of the message when the server supports it.
        if (useSmallMessages && message is ISmallMessage)
        {
            var smallMessage:IMessage = ISmallMessage(message).getSmallMessage();
            if (smallMessage != null)
                message = smallMessage;
        }

        if (socket == null || socket.readyState != SOCKET_OPEN)
        {
            var errorMsg:ErrorMessage = new ErrorMessage();
            errorMsg.correlationId = msgResp.message.messageId;
            errorMsg.faultCode = "Client.Error.MessageSend";
            errorMsg.faultString = "Send failed";
            errorMsg.faultDetail = "The channel '" + id + "' has no open connection to '" + endpoint + "'.";
            msgResp.status(errorMsg);
            return;
        }

        sendPacket(message, {result: msgResp.result, status: msgResp.status});
    }

    /**
     *  @private
     */
    override protected function connectTimeoutHandler(event:Event):void
    {
        shutdownSocket();
        super.connectTimeoutHandler(event);
    }

    //--------------------------------------------------------------------------
    //
    // Protected Methods
    //
    //--------------------------------------------------------------------------

    /**
     *  @private
     *  Dispatches a message the server pushed.
     */
    protected function receive(msg:IMessage):void
    {
        if (Log.isDebug())
            _log.debug("'{0}' channel got message\n{1}\n", id, msg.toString());

        dispatchEvent(MessageEvent.createEvent(MessageEvent.MESSAGE, msg));
    }

    //--------------------------------------------------------------------------
    //
    // Private Methods
    //
    //--------------------------------------------------------------------------

    /**
     *  @private
     *  The endpoint's absolute URL with an HTTP scheme, for the session request.
     *  A relative channel URL becomes "ws:path", which a browser resolves against
     *  the page only for the page's own scheme, so it is resolved here.
     */
    private function get sessionURL():String
    {
        var url:String = endpoint;
        var httpProtocol:String = protocol == "wss" ? "https:" : "http:";

        if (/^wss?:\/\//i.test(url))
            return url.replace(/^wss?:/i, httpProtocol);

        var resolved:URL = new URL(url.replace(/^wss?:/i, ""), document.baseURI);
        resolved.protocol = httpProtocol;
        return resolved.href;
    }

    /**
     *  @private
     *  The endpoint's absolute URL, for the socket.
     */
    private function get socketURL():String
    {
        return sessionURL.replace(/^http/i, "ws");
    }

    /**
     *  @private
     */
    private function openSocket():void
    {
        try
        {
            socket = new WebSocket(socketURL);
        }
        catch (e:Error)
        {
            connectFailed(ChannelFaultEvent.createEvent(this, false, "Channel.Connect.Failed", "error",
                e.message + " url: '" + endpoint + "'"));
            return;
        }

        socket.binaryType = "arraybuffer";
        socket.addEventListener("open", socketOpenHandler);
        socket.addEventListener("message", socketMessageHandler);
        socket.addEventListener("close", socketCloseHandler);
    }

    /**
     *  @private
     *  Closes the socket, without handling its close, and forgets the requests
     *  waiting for responses: their responders fault when the channel disconnects.
     */
    private function shutdownSocket():void
    {
        sessionRequest = null;
        pending = {};

        if (socket == null)
            return;

        socket.removeEventListener("open", socketOpenHandler);
        socket.removeEventListener("message", socketMessageHandler);
        socket.removeEventListener("close", socketCloseHandler);

        if (socket.readyState == SOCKET_CONNECTING || socket.readyState == SOCKET_OPEN)
            socket.close(CLOSE_NORMAL);

        socket = null;
    }

    /**
     *  @private
     *  Sends a message in its own packet.
     *
     *  @param handlers Called with the response ({result:Function, status:Function}), or null.
     */
    private function sendPacket(message:IMessage, handlers:Object):void
    {
        var responseURI:String = "/" + (++requestNumber);

        var body:MessageBody = new MessageBody();
        body.targetURI = null;
        body.responseURI = responseURI;
        body.data = [message];

        var packet:ActionMessage = new ActionMessage();
        packet.bodies = [body];

        var bytes:AMFBinaryData = ActionMessageCodec.encode(packet);

        if (handlers != null)
            pending[responseURI] = handlers;

        socket.send(new Uint8Array(bytes.data as ArrayBuffer, 0, bytes.length));
    }

    /**
     *  @private
     *  Pings the server over the new socket (or logs in, with credentials), which
     *  also tells the client its RoyaleClient id.
     */
    private function socketOpenHandler(event:Object):void
    {
        var msg:CommandMessage = new CommandMessage();
        if (credentials != null)
        {
            msg.operation = CommandMessage.LOGIN_OPERATION;
            msg.body = credentials;
        }
        else
        {
            msg.operation = CommandMessage.CLIENT_PING_OPERATION;
        }

        // Report the messaging version for this Channel.
        msg.headers[CommandMessage.MESSAGING_VERSION] = messagingVersion;

        // Indicate if requesting the dynamic configuration from the server.
        if (ServerConfig.needsConfig(this))
            msg.headers[CommandMessage.NEEDS_CONFIG_HEADER] = true;

        setRoyaleClientIdOnMessage(msg);
        sendPacket(msg, {result: pingResultHandler, status: pingFaultHandler});

        if (Log.isDebug())
            _log.debug("'{0}' pinging endpoint.", id);
    }

    /**
     *  @private
     */
    private function pingResultHandler(msg:IMessage):void
    {
        if (msg != null)
        {
            ServerConfig.updateServerConfigData(msg.body as ConfigMap, endpoint);
            applyServerHeaders(msg);
        }

        connectSuccess();

        if (credentials != null && !(msg is ErrorMessage))
            setAuthenticated(true);
    }

    /**
     *  @private
     */
    private function pingFaultHandler(msg:IMessage):void
    {
        var error:ErrorMessage = msg as ErrorMessage;
        var faultEvent:ChannelFaultEvent;

        // An authentication fault means we reached the server, so we're connected.
        if (error != null && error.faultCode == "Client.Authentication")
        {
            pingResultHandler(msg);
            faultEvent = ChannelFaultEvent.createEvent(this, false, "Channel.Authentication.Error", "warn", error.faultString);
            faultEvent.rootCause = msg;
            dispatchEvent(faultEvent);
            return;
        }

        if (msg != null)
            applyServerHeaders(msg);

        shutdownSocket();
        faultEvent = ChannelFaultEvent.createEvent(this, false, "Channel.Ping.Failed", "error",
            (error != null ? error.faultString : "") + " url: '" + endpoint + "'");
        faultEvent.rootCause = msg;
        connectFailed(faultEvent);
    }

    /**
     *  @private
     *  Takes the RoyaleClient id and messaging version the server reported.
     */
    private function applyServerHeaders(msg:IMessage):void
    {
        if (msg.headers == null)
            return;

        if (RoyaleClient.getInstance().id == null && msg.headers[AbstractMessage.FLEX_CLIENT_ID_HEADER] != null)
            RoyaleClient.getInstance().id = msg.headers[AbstractMessage.FLEX_CLIENT_ID_HEADER];

        if (msg.headers[CommandMessage.MESSAGING_VERSION] != null)
            handleServerMessagingVersion(msg.headers[CommandMessage.MESSAGING_VERSION] as Number);
    }

    /**
     *  @private
     *  Hands each body of a packet to the request it answers, or dispatches it as a
     *  pushed message.
     */
    private function socketMessageHandler(event:Object):void
    {
        var packet:ActionMessage;
        try
        {
            packet = ActionMessageCodec.decode(event.data);
        }
        catch (e:Error)
        {
            if (Log.isError())
                _log.error("'{0}' channel could not read a message: {1}", id, e.message);
            return;
        }

        for each (var body:MessageBody in packet.bodies)
        {
            if (body.targetURI == PUSH_TARGET_URI)
                handlePush(body.data as IMessage);
            else
                handleResponse(body.targetURI, body.data as IMessage);
        }
    }

    /**
     *  @private
     */
    private function handlePush(msg:IMessage):void
    {
        // The server ended the client's session; it closes the socket next.
        if (msg is CommandMessage && CommandMessage(msg).operation == CommandMessage.DISCONNECT_OPERATION)
        {
            serverDisconnected = true;
            return;
        }

        if (msg != null)
            receive(msg);
    }

    /**
     *  @private
     *  Hands a response to its request's handlers: the target URI is the request's
     *  response URI followed by /onResult or /onStatus.
     */
    private function handleResponse(targetURI:String, msg:IMessage):void
    {
        var slash:int = targetURI != null ? targetURI.lastIndexOf("/") : -1;
        if (slash <= 0)
            return;

        var responseURI:String = targetURI.substring(0, slash);
        var handlers:Object = pending[responseURI];
        if (handlers == null)
            return; // The request was abandoned (a reconnect) or timed out.

        delete pending[responseURI];

        if (targetURI.substring(slash + 1) == "onResult")
            handlers.result(msg);
        else
            handlers.status(msg);
    }

    /**
     *  @private
     */
    private function socketCloseHandler(event:Object):void
    {
        var wasOpen:Boolean = connected;
        var rejected:Boolean = serverDisconnected || event.code == CLOSE_POLICY_VIOLATION;

        _closeCode = event.code;
        _closeReason = event.reason;

        if (Log.isInfo())
            _log.info("'{0}' channel's connection closed: {1} {2}", id, event.code, event.reason);

        shutdownSocket();

        if (wasOpen)
        {
            disconnectSuccess(rejected);
            return;
        }

        var faultEvent:ChannelFaultEvent = ChannelFaultEvent.createEvent(this, false, "Channel.Connect.Failed", "error",
            "The connection closed (" + event.code + (event.reason ? " " + event.reason : "") + ") url: '" + endpoint + "'",
            rejected);
        connectFailed(faultEvent);
    }
}

}
