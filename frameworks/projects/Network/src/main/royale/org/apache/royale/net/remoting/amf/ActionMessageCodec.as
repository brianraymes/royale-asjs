////////////////////////////////////////////////////////////////////////////////
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
//
////////////////////////////////////////////////////////////////////////////////

package org.apache.royale.net.remoting.amf
{
import org.apache.royale.net.remoting.messages.ActionMessage;
import org.apache.royale.net.remoting.messages.MessageBody;
import org.apache.royale.net.remoting.messages.MessageHeader;

/**
 *  Reads and writes AMF packets: the ActionMessages that AMF channels exchange with a server,
 *  over HTTP (AMFNetConnection) or WebSockets.
 *
 *  @langversion 3.0
 *  @playerversion Flash 9
 *  @playerversion AIR 1.1
 *  @productversion Royale 1.0.0
 */
public class ActionMessageCodec
{
    private static const UNKNOWN_CONTENT_LENGTH:int = 1;
    private static const AMF0_BOOLEAN:int = 1;
    private static const NULL_STRING:String = "null";
    private static const AMF0_AMF3:int = 17;

    /**
     *  Writes a packet as AMF bytes.
     *
     *  @param message The packet.
     *  @return Its bytes.
     */
    COMPILE::JS
    public static function encode(message:ActionMessage):AMFBinaryData
    {
        var bytes:AMFBinaryData = new AMFBinaryData();
        writeMessage(bytes, message);
        return bytes;
    }

    /**
     *  Reads a packet from AMF bytes.
     *
     *  @param bytes The packet's bytes, an ArrayBuffer.
     *  @return The packet.
     */
    COMPILE::JS
    public static function decode(bytes:Object):ActionMessage
    {
        return readMessage(new AMFBinaryData(bytes));
    }

    COMPILE::JS
    public static function writeMessage(writer:AMFBinaryData, message:ActionMessage):void
    {
        try {
            writer.writeShort(message.version);
	        var l:uint = message.headers.length;
            writer.writeShort(l);
            var i:uint;
            for (i=0; i<l; i++) {
                writeHeader(writer, message.headers[i]);
            }
            l = message.bodies.length;
            writer.writeShort(l);
            for (i=0; i<l; i++) {
                writeBody(writer, message.bodies[i]);
            }
        } catch (e:Error) {
            console.log(e);
        }
    }

    COMPILE::JS
    public static function writeHeader(writer:AMFBinaryData, header:MessageHeader):void
    {
        writer.writeUTF(header.name);
        writer.writeBoolean(header.mustUnderstand);
        writer.writeInt(UNKNOWN_CONTENT_LENGTH);
        //writer.writeObject(header.data);
        trace('not sending header data:', header.data);
        writer.writeByte(AMF0_BOOLEAN);
        writer.writeBoolean(true);
    }

    COMPILE::JS
    public static function writeBody(writer:AMFBinaryData, body:MessageBody):void
    {
        if (body.targetURI == null) {
            writer.writeUTF(NULL_STRING);
        } else {
            writer.writeUTF(body.targetURI);
        }
        if (body.responseURI == null) {
            writer.writeUTF(NULL_STRING);
        } else {
            writer.writeUTF(body.responseURI);
        }
        writer.writeInt(UNKNOWN_CONTENT_LENGTH);
 
        writer.writeByte(AMF0_AMF3);
        writer.writeObject(body.data);

    }

    COMPILE::JS
    public static function readMessage(reader:AMFBinaryData):ActionMessage
    {
        var message:ActionMessage = new ActionMessage();
        message.version = reader.readUnsignedShort();
        reader.objectEncoding = message.version;
        var headerCount:uint = reader.readUnsignedShort();
        for (var i:uint = 0; i < headerCount; i++) {
            message.headers.push(readHeader(reader));
        }
        var bodyCount:uint = reader.readUnsignedShort();
        for (i = 0; i < bodyCount; i++) {
            message.bodies.push(readBody(reader));
        }
        return message;
    }

    COMPILE::JS
    public static function readHeader(reader:AMFBinaryData):MessageHeader
    {
        var header:MessageHeader = new MessageHeader();
        header.name = reader.readUTF();
        header.mustUnderstand = reader.readBoolean();
        //reader.pos += 4; //length
        //reader.reset();
		var len:uint = reader.readUnsignedInt();
		//trace('readHeader len',len);
        var type:uint = reader.readUnsignedByte();
        if (type != 2) { //amf0 string
            throw "Only string header data supported.";
        }
        header.data = reader.readUTF();
        //trace('readHeader data:',header.data);
        return header;
    }

    COMPILE::JS
    public static function readBody(reader:AMFBinaryData):MessageBody
    {
        var body:MessageBody = new MessageBody();
        body.targetURI = reader.readUTF();
        body.responseURI = reader.readUTF();
        //reader.pos += 4; //length
        var len:uint = reader.readUnsignedInt();
        //trace('readBody len',len);
       //reader.reset();
        body.data = reader.readObject();
        return body;
    }
}

}
