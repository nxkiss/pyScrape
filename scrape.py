import asyncio
import json
import websockets
import aiohttp
import time
import logging
from typing import Optional, Dict, Any, List
from datetime import datetime
import os
import random
import shutil
# Set up logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class FixedDiscordGateway:
    def __init__(self, token: str, output_file: str = 'discord_members.json'):
        self.token = token
        self.output_file = output_file
        self.gateway_url = None
        self.websocket = None
        self.session_id = None
        self.sequence = None
        self.heartbeat_interval = None
        self.heartbeat_task = None
        self.user_id = None
        self.members_data = {}
        self.guild_info = {}
        self.raw_data_folder = "raw_discord_data"
        self.request_count = 0
        self.last_request_time = 0
        self.connection_alive = True
        self.active_ranges = {}  # Track active ranges per channel
        self.use_opcode_14 = False  # Toggle between opcode 14 and 37
        
        # Create raw data folder
        if not os.path.exists(self.raw_data_folder):
            os.makedirs(self.raw_data_folder)
            logger.info(f"Created folder: {self.raw_data_folder}")
    
    async def get_gateway_url(self) -> str:
        """Get the gateway URL from Discord API"""
        headers = {
            'Authorization': f'{self.token}',
            'Content-Type': 'application/json'
        }
        
        async with aiohttp.ClientSession() as session:
            async with session.get('https://discord.com/api/v10/gateway', headers=headers) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return data['url']
                else:
                    raise Exception(f"Failed to get gateway URL: {resp.status}")
    
    async def safe_delay(self, base_delay: float = 3.0):
        """Conservative delay to avoid rate limits"""
        current_time = time.time()
        time_since_last = current_time - self.last_request_time

        # Add random jitter
        jitter = random.uniform(0.5, 2.0)
        actual_delay = base_delay + jitter
        
        if time_since_last < actual_delay:
            wait_time = actual_delay - time_since_last
            logger.info(f"Rate limiting: waiting {wait_time:.1f}s")
            # Use smaller sleep chunks to not block heartbeat
            for _ in range(int(wait_time)):
                await asyncio.sleep(1)
            await asyncio.sleep(wait_time % 1)
        
        # Progressive delay based on request count (reduced max delay)
        if self.request_count > 10:
            extra_delay = min((self.request_count - 10) * 0.3, 5)  # Max 5s instead of 10s
            logger.info(f"Progressive delay: +{extra_delay:.1f}s")
            # Sleep in chunks
            for _ in range(int(extra_delay)):
                await asyncio.sleep(1)
            await asyncio.sleep(extra_delay % 1)
        
        self.last_request_time = time.time()
        self.request_count += 1
    
    async def send_member_request_opcode_14(self, guild_id: str, channel_id: str, ranges: List[List[int]]):
        """Send member request using opcode 14 with correct format"""
        if not self.connection_alive:
            logger.warning("Connection not alive, skipping request")
            return False
            
        await self.safe_delay()
        
        # Opcode 14 format - channels field maps channel IDs to array of ranges
        payload = {
            "op": 14,
            "d": {
                "guild_id": guild_id,  # String
                "typing": True,
                "threads": False,
                "activities": True,
                "members": [],
                "channels": {
                    channel_id: ranges  # channel_id (string) -> [[start, end], ...]
                }
            }
        }
        
        try:
            await self.websocket.send(json.dumps(payload))
            logger.info(f"Opcode 14 sent: {len(ranges)} ranges for channel {channel_id}")
            return True
        except Exception as e:
            logger.error(f"Failed to send opcode 14: {e}")
            self.connection_alive = False
            return False
    
    async def send_member_request_opcode_37(self, guild_id: str, channel_id: str, ranges: List[List[int]]):
        """Send member request using opcode 37 with correct format"""
        if not self.connection_alive:
            logger.warning("Connection not alive, skipping request")
            return False
            
        await self.safe_delay()
        
        # Opcode 37 format - wrapped in subscriptions
        payload = {
            "op": 37,
            "d": {
                "subscriptions": {
                    guild_id: {
                        "typing": True,
                        "threads": True,
                        "activities": True,
                        "members": [],
                        "member_updates": False,
                        "channels": {
                            channel_id: ranges  # channel_id (string) -> [[start, end], ...]
                        },
                        "thread_member_lists": []
                    }
                }
            }
        }
        
        try:
            await self.websocket.send(json.dumps(payload))
            logger.info(f"Opcode 37 sent: {len(ranges)} ranges for channel {channel_id}")
            return True
        except Exception as e:
            logger.error(f"Failed to send opcode 37: {e}")
            self.connection_alive = False
            return False
    
    async def send_member_request(self, guild_id: str, channel_id: str, ranges: List[List[int]]):
        """Send member request using the appropriate opcode"""
        if self.use_opcode_14:
            return await self.send_member_request_opcode_14(guild_id, channel_id, ranges)
        else:
            return await self.send_member_request_opcode_37(guild_id, channel_id, ranges)
    
    async def progressive_member_scan(self, guild_id: str, channel_id: str, max_members: int = 200000):
        """Progressively scan for members using overlap method"""
        chunk_size = 100  # Standard chunk size
        successful_requests = 0
        empty_responses = 0
        max_empty_before_stop = 5
        max_concurrent_ranges = 3  # Discord typically handles 2-3 ranges well
        max_requests_per_session = 80  # Limit requests per session to avoid detection
        
        logger.info(f"Starting progressive scan up to {max_members} members...")
        logger.info(f"Using opcode: {14 if self.use_opcode_14 else 37}")
        
        # Initialize with first range
        current_ranges = [[0, 99]]
        self.active_ranges[channel_id] = current_ranges
        
        # Send initial request
        success = await self.send_member_request(guild_id, channel_id, current_ranges)
        if not success:
            logger.error("Failed initial request")
            return
        
        await asyncio.sleep(3)  # Wait for initial response
        
        # Progressive scanning with overlap method
        for start in range(100, max_members, chunk_size):
            if not self.connection_alive:
                logger.warning("Connection lost, stopping scan")
                break
            
            # Check if we've hit the request limit for this session
            if successful_requests >= max_requests_per_session:
                logger.info(f"Reached session limit ({max_requests_per_session} requests). Consider reconnecting.")
                break
            
            end = min(start + chunk_size - 1, max_members - 1)
            new_range = [start, end]
            
            # Update ranges using overlap method
            if len(current_ranges) >= max_concurrent_ranges:
                # Remove oldest range when at max
                current_ranges.pop(0)
            
            current_ranges.append(new_range)
            
            members_before = len(self.members_data)
            success = await self.send_member_request(guild_id, channel_id, current_ranges.copy())
            
            if success:
                successful_requests += 1
                # Wait for response
                await asyncio.sleep(2)
                
                # Check if we got new members
                members_after = len(self.members_data)
                if members_after == members_before:
                    empty_responses += 1
                    logger.info(f"No new members in range {new_range} (empty: {empty_responses})")
                else:
                    empty_responses = 0
                    new_members = members_after - members_before
                    logger.info(f"Found {new_members} new members (Total: {members_after})")
                
                # Stop if too many empty responses
                if empty_responses >= max_empty_before_stop:
                    logger.info(f"Stopping scan - {max_empty_before_stop} consecutive empty responses")
                    break
                
                # Progress update
                if successful_requests % 10 == 0:
                    logger.info(f"Progress: {successful_requests} requests, {len(self.members_data)} members")
                    logger.info(f"Active ranges: {current_ranges}")
                
                # Try switching opcodes if getting too many empty responses
                if empty_responses >= 3 and self.use_opcode_14:
                    logger.info("Switching to opcode 37...")
                    self.use_opcode_14 = False
                    empty_responses = 0  # Reset counter
                
            else:
                logger.warning(f"Failed request for ranges ending at {end}")
                # Try switching opcodes on failure
                self.use_opcode_14 = not self.use_opcode_14
                logger.info(f"Switching to opcode {14 if self.use_opcode_14 else 37}")
                await asyncio.sleep(5)  # Longer delay after failure
        
        logger.info(f"Scan complete! {successful_requests} successful requests, {len(self.members_data)} total members")
    
    async def identify(self):
        """Send identify payload to authenticate"""
        identify_payload = {
            "op": 2,
            "d": {
                "token": self.token,
                "capabilities": 16381,
                "properties": {
                    "os": "Windows",
                    "browser": "Chrome",
                    "device": ""
                },
                "compress": False,
                "client_state": {
                    "guild_versions": {},
                    "highest_last_message_id": "0",
                    "read_state_version": 0,
                    "user_guild_settings_version": -1,
                    "user_settings_version": -1,
                    "private_channels_version": "0",
                    "guild_join_requests": []
                }
            }
        }
        
        await self.websocket.send(json.dumps(identify_payload))
        logger.info("Sent identify payload")
    
    async def heartbeat(self):
        """Send heartbeat to keep connection alive with better error handling"""
        heartbeat_failures = 0
        max_failures = 3
        
        while self.connection_alive and heartbeat_failures < max_failures:
            try:
                interval = self.heartbeat_interval / 1000
                # Add small jitter to avoid exact timing
                jitter = random.uniform(-0.5, 0.5)
                await asyncio.sleep(interval + jitter)
                
                if self.connection_alive and self.websocket:
                    heartbeat_payload = {
                        "op": 1,
                        "d": self.sequence
                    }
                    await self.websocket.send(json.dumps(heartbeat_payload))
                    logger.debug(f"♥ Heartbeat sent (seq: {self.sequence})")
                    heartbeat_failures = 0  # Reset on success
                    
            except asyncio.CancelledError:
                logger.info("Heartbeat task cancelled")
                break
            except websockets.exceptions.ConnectionClosed:
                logger.warning("Connection closed during heartbeat")
                self.connection_alive = False
                break
            except Exception as e:
                heartbeat_failures += 1
                logger.error(f"Heartbeat error ({heartbeat_failures}/{max_failures}): {e}")
                if heartbeat_failures >= max_failures:
                    logger.error("Too many heartbeat failures, marking connection as dead")
                    self.connection_alive = False
                    break
                await asyncio.sleep(1)  # Brief pause before retry
    
    def save_raw_response(self, data: Dict[Any, Any], response_type: str):
        """Save raw response to separate folder"""
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")[:-3]
        filename = f"{response_type}_{timestamp}.json"
        filepath = os.path.join(self.raw_data_folder, filename)
        
        try:
            with open(filepath, 'w', encoding='utf-8') as f:
                json.dump(data, f, indent=2, ensure_ascii=False)
            logger.debug(f"Raw response saved: {filename}")
        except Exception as e:
            logger.error(f"Error saving raw response: {e}")
    
    async def handle_message(self, message: str):
        """Handle incoming WebSocket messages"""
        try:
            data = json.loads(message)
            op = data.get('op')
            d = data.get('d')
            
            # Update sequence number
            if data.get('s') is not None:
                self.sequence = data['s']
            
            if op == 10:  # Hello
                self.heartbeat_interval = d['heartbeat_interval']
                logger.info(f"Hello received! Heartbeat: {self.heartbeat_interval}ms")
                
                # Start heartbeat task
                self.heartbeat_task = asyncio.create_task(self.heartbeat())
                
                # Send identify
                await self.identify()
                
            elif op == 11:  # Heartbeat ACK
                logger.debug("♥ Heartbeat ACK")
                
            elif op == 0:  # Dispatch
                event_type = data.get('t')
                if event_type == 'READY':
                    self.session_id = d['session_id']
                    self.user_id = d['user']['id']
                    logger.info(f"✅ Ready! User: {self.user_id}")
                    self.save_raw_response(d, "ready")
                    
                elif event_type == 'GUILD_MEMBER_LIST_UPDATE':
                    logger.info("📋 Member list update received")
                    self.save_raw_response(d, f"member_list_{len(self.members_data)}")
                    self.handle_member_list_update(d)
                
                elif event_type == 'GUILD_CREATE':
                    guild_data = d
                    self.guild_info = {
                        'id': guild_data.get('id'),
                        'name': guild_data.get('name'),
                        'icon': guild_data.get('icon'),
                        'member_count': guild_data.get('member_count'),
                        'owner_id': guild_data.get('owner_id')
                    }
                    logger.info(f"🏰 Guild: {guild_data.get('name')} ({guild_data.get('member_count')} members)")
                    self.save_raw_response(d, "guild_create")
                    
        except json.JSONDecodeError as e:
            logger.error(f"JSON decode error: {e}")
        except Exception as e:
            logger.error(f"Message handling error: {e}")
    
    def handle_member_list_update(self, data: Dict[Any, Any]):
        """Handle guild member list updates with operation types"""
        try:
            members_added = 0
            
            if 'ops' in data:
                for op in data['ops']:
                    op_type = op.get('op')
                    
                    if op_type == 'SYNC':
                        # SYNC operation contains member data
                        if 'items' in op:
                            for item in op['items']:
                                if 'member' in item:
                                    member_data = self.extract_member_data(item)
                                    if member_data:
                                        user_id = member_data['user_id']
                                        if user_id not in self.members_data:
                                            self.members_data[user_id] = member_data
                                            members_added += 1
                    
                    elif op_type in ['INSERT', 'UPDATE']:
                        # INSERT and UPDATE operations
                        if 'item' in op and 'member' in op['item']:
                            member_data = self.extract_member_data(op['item'])
                            if member_data:
                                user_id = member_data['user_id']
                                if user_id not in self.members_data:
                                    self.members_data[user_id] = member_data
                                    members_added += 1
            
            if members_added > 0:
                logger.info(f"➕ Added {members_added} members (Total: {len(self.members_data)})")
                self.save_members_to_json()
            
        except Exception as e:
            logger.error(f"Error processing member update: {e}")
    
    def extract_member_data(self, item: Dict[Any, Any]) -> Optional[Dict[Any, Any]]:
        """Extract member data from item"""
        try:
            if 'member' not in item:
                return None
                
            member = item['member']
            user = member.get('user', {})
            user_id = user.get('id')
            
            if not user_id:
                return None
            
            member_info = {
                                        'user_id': user_id,
                                        'username': user.get('username', ''),
                                        'global_name': user.get('global_name'),
                                        'display_name': user.get('display_name'),
                                        'discriminator': user.get('discriminator', '0'),
                                        'avatar': user.get('avatar'),
                                        'avatar_url': f"https://cdn.discordapp.com/avatars/{user_id}/{user.get('avatar')}.png" if user.get('avatar') else None,
                                        'bot': user.get('bot', False),
                                        'system': user.get('system', False),
                                        'public_flags': user.get('public_flags', 0),
                                        'primary_guild': user.get('primary_guild'),
                                        'avatar_decoration_data': user.get('avatar_decoration_data'),
                                        'collectibles': user.get('collectibles'),
                                        'nick': member.get('nick'),
                                        'roles': member.get('roles', []),
                                        'joined_at': member.get('joined_at'),
                                        'premium_since': member.get('premium_since'),
                                        'deaf': member.get('deaf', False),
                                        'mute': member.get('mute', False),
                                        'pending': member.get('pending', False),
                                        'permissions': member.get('permissions'),
                                        'communication_disabled_until': member.get('communication_disabled_until'),
                                        'flags': member.get('flags', 0),
                                        'banner': member.get('banner'),
                                        'presence_status': member.get('presence', {}).get('status'),
                                        'client_status': member.get('presence', {}).get('client_status'),
                                        'activities': member.get('presence', {}).get('activities', []),
                                        'retrieved_at': datetime.now().isoformat()
            }
            
            # Add presence if available
            if 'presence' in item:
                presence = item['presence']
                member_info.update({
                    'status': presence.get('status'),
                    'activities': presence.get('activities', []),
                    'client_status': presence.get('client_status', {})
                })
            
            return member_info
            
        except Exception as e:
            logger.error(f"Error extracting member data: {e}")
            return None
    
    def save_members_to_json(self):
        """Save all collected member data to JSON file"""
        try:
            output_data = {
                'metadata': {
                    'total_members': len(self.members_data),
                    'retrieved_at': datetime.now().isoformat(),
                    'guild_info': self.guild_info,
                    'requests_sent': self.request_count,
                    'opcode_used': 14 if self.use_opcode_14 else 37
                },
                'members': self.members_data
            }
            
            with open(self.output_file, 'w', encoding='utf-8') as f:
                json.dump(output_data, f, indent=2, ensure_ascii=False)
            
        except Exception as e:
            logger.error(f"Error saving members: {e}")
    
    async def connect(self):
        """Connect to Discord gateway"""
        try:
            if not self.gateway_url:
                self.gateway_url = await self.get_gateway_url()
                logger.info(f"🌐 Gateway: {self.gateway_url}")
            
            uri = f"{self.gateway_url}/?v=10&encoding=json"
            async with websockets.connect(uri, max_size=None) as websocket:
                self.websocket = websocket
                self.connection_alive = True
                logger.info("🔗 Connected to Discord gateway")
                
                async for message in websocket:
                    await self.handle_message(message)
                    
        except websockets.exceptions.ConnectionClosed as e:
            logger.warning(f"⚠️ Connection closed: {e}")
            self.connection_alive = False
        except Exception as e:
            logger.error(f"Connection error: {e}")
            self.connection_alive = False
        finally:
            if self.heartbeat_task:
                self.heartbeat_task.cancel()

# Main execution function
async def scrape_server_correctly(token: str, guild_id: str, channel_id: str, 
                                output_file: str = 'discord_members.json',
                                max_members: int = 200000):
    """Scrape Discord server using correct lazy guild loading with reconnection support"""
    
    all_members = {}
    last_scanned_index = 0
    session_count = 0
    max_sessions = 3  # Maximum reconnection attempts
    
    while session_count < max_sessions and last_scanned_index < max_members:
        session_count += 1
        logger.info(f"\n🔄 Session {session_count} starting...")
        
        gateway = FixedDiscordGateway(token, output_file)
        # Restore previously collected members
        gateway.members_data = all_members.copy()
        
        try:
            # Start connection
            connection_task = asyncio.create_task(gateway.connect())
            
            # Wait for connection
            logger.info("⏳ Establishing connection...")
            await asyncio.sleep(10)
            
            if gateway.connection_alive and gateway.websocket and gateway.session_id:
                logger.info("✅ Connection established! Starting member collection...")
                logger.info(f"📊 Resuming from index ~{last_scanned_index} with {len(all_members)} existing members")
                
                # Modify the scan to start from last position
                if last_scanned_index > 0:
                    # Start scanning from where we left off
                    gateway.request_count = 0  # Reset request count for new session
                    
                # Start progressive scanning
                await gateway.progressive_member_scan(guild_id, channel_id, max_members)
                
                # Update our collected members
                all_members.update(gateway.members_data)
                
                # Calculate approximate last scanned index
                last_scanned_index = len(all_members)
                
                # If we completed successfully or hit empty responses, we're done
                if gateway.request_count < 80:  # Less than session limit means we finished
                    logger.info("✅ Scanning completed successfully!")
                    break
                    
            else:
                logger.error("❌ Failed to establish connection")
                break
                
        except Exception as e:
            logger.error(f"❌ Session error: {e}")
            
        finally:
            if 'connection_task' in locals():
                connection_task.cancel()
            
        # Wait before reconnecting
        if session_count < max_sessions and last_scanned_index < max_members:
            wait_time = min(30 * session_count, 120)  # Progressive backoff
            logger.info(f"⏳ Waiting {wait_time}s before reconnecting...")
            await asyncio.sleep(wait_time)
    
    # Final save with all collected members
    logger.info("⏳ Final data save...")
    final_output = {
        'metadata': {
            'total_members': len(all_members),
            'retrieved_at': datetime.now().isoformat(),
            'sessions_used': session_count,
            'guild_id': guild_id
        },
        'members': all_members
    }
    
    with open(output_file, 'w', encoding='utf-8') as f:
        json.dump(final_output, f, indent=2, ensure_ascii=False)
    
    
    logger.info("="*60)
    logger.info("🎉 COLLECTION COMPLETE!")
    logger.info(f"📊 Total members: {len(all_members)}")
    logger.info(f"🔄 Sessions used: {session_count}")
    logger.info(f"💾 Output file: {output_file}")
    logger.info("="*60)
    shutil.rmtree("./raw_discord_data")
    return all_members

# Usage
async def main():
    TOKEN = ""
    GUILD_ID = ""
    CHANNEL_ID = ""
    OUTPUT_FILE = "scrape.json"
    MAX_MEMBERS = 1000  # Can handle 100k+ servers
    
    await scrape_server_correctly(TOKEN, GUILD_ID, CHANNEL_ID, OUTPUT_FILE, MAX_MEMBERS)

if __name__ == "__main__":
    asyncio.run(main())