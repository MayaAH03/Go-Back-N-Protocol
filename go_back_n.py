import logging
import queue
import threading
import time
from queue import Queue


class GBN_sender:
    
    #Constructor
    def __init__(self, input_file, window_size, packet_len, nth_packet, send_queue, ack_queue, timeout_interval, logger):
        self.input_file = input_file
        self.window_size = window_size
        self.packet_len = packet_len
        self.nth_packet = nth_packet
        self.send_queue = send_queue
        self.ack_queue = ack_queue
        self.timeout_interval = timeout_interval
        self.logger = logger
        logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(message)s")
        self.base = 0

        self.packets = self.prepare_packets()
        self.acks_list = [False] * len(self.packets)
        self.packet_timers = [None] * len(self.packets)
        self.dropped_list = []

        #This will keep track of how many packets were sent
        self.send_count = 0



    def prepare_packets(self):
        with open(self.input_file, 'r') as file:
            data = file.read()

        # Convert data to binary with 8 bits per character
        binary_data = ''.join(format(ord(char), '08b') for char in data)

        # See how many available bits for data (packet_len - 16 bits for sequence number)
        data_bits = self.packet_len - 16
        packets = []

        # Split binary data into chunks with sequence numbers
        for seq_num in range(0, len(binary_data), data_bits):
            # Get chunk of data bits
            data_chunk = binary_data[seq_num:seq_num + data_bits]
            
            # Pad sequence number to 16 bits
            seq_num_bits = format(seq_num // data_bits, '016b')
            
            # Form the packet
            packet = data_chunk + seq_num_bits
            packets.append(packet)
        
        return packets

    def send_packets(self):
         # Send all packets within the sliding window starting from base
        for i in range(self.base, min(self.base + self.window_size, len(self.packets))):
            self.logger.info(f"Sender: sending packet {i}")

            #Reached the packet that should be dropped 
            if i not in self.dropped_list and (self.send_count+1) % self.nth_packet == 0:  
                #adding the sequence number to the dropped list and incrementing how many packets have been sent
                self.dropped_list.append(i)
                self.logger.info(f"Sender: packet {i} dropped")

            else: 
                # Enqueue the packet for sending
                self.send_queue.put(self.packets[i])
            # Start the timer for the packet and increment the send count
            self.packet_timers[i] = time.time()
            self.send_count += 1
    
    def send_next_packet(self):
        self.base += 1
        # move to new window range after last packet sent
        last_packet = self.base + self.window_size - 1
        if last_packet < len(self.packets):
            next_packet = self.packets[last_packet]
        else: #nothing to do if last packet is sent in t
            return
            
        self.logger.info(f"Sender: sending packet {last_packet}")
        #determine if packet to be dropped
        if ((self.send_count +1) % self.nth_packet == 0) and not last_packet in self.dropped_list:
            self.dropped_list.append(last_packet)
            self.logger.info(f"Sender: packet {last_packet} dropped")

        else:
            self.send_queue.put(next_packet)
        self.packet_timers[last_packet] = time.time()
        self.send_count += 1


    def check_timers(self):
        current_time = time.time()
        # Check timeouts for each packet in the window
        for i in range(self.base, min(self.base + self.window_size, len(self.packets))):
            if self.packet_timers[i] != 0.0 and (current_time - self.packet_timers[i] > self.timeout_interval) and (not self.acks_list[i]):
                self.logger.info(f"Sender: packet {i} timed out")
                 # timeout occurred
                return True 
        # No timeouts occurred
        return False  

    def receive_acks(self):
        try:
            while not all(self.acks_list):
                try:
                    # Receive and process acknowledgments
                    ack = self.ack_queue.get(timeout=1)

                    #ignore out of order/invalid acknowledgement
                    if self.acks_list[ack]:
                        self.logger.info(f"Sender: ack {ack} received, Ignoring")
                    
                    #New acknowledgement
                    else: 
                        self.acks_list[ack] = True
                        self.logger.info(f"Sender: ack {ack} received")
                        self.send_next_packet()
                except queue.Empty:
                    continue  # No acks received within the timeout, continue to next iteration
        except Exception as e:
            self.logger.info(f"Sender: Error receiving acks: {e}")
       
              
    def run(self):
        # Initial packet sending within the window
        self.send_packets()

        # Start a thread for receiving acks
        ack_thread = threading.Thread(target=self.receive_acks)
        ack_thread.start()

        while self.base != len(self.packets):
            # Check for timeouts and retransmit if needed
            if self.check_timers():
                # Retransmit all packets in the window if a timeout occurred
                self.send_packets()
            time.sleep(0.1) 

        # Notify the receiver that transmision is complete
        self.send_queue.put(None)
        self.logger.info("Sender: End of transmission signal sent. All packets sent.")
        ack_thread.join()  # Wait for the acknowledgment thread to finish
    
class GBN_receiver:
    def __init__(self, output_file, send_queue, ack_queue, logger):
        self.output_file = output_file
        self.send_queue = send_queue
        self.ack_queue = ack_queue
        self.logger = logger
        logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(message)s")
        self.packet_list = []
        self.expected_seq_num = 0

    def process_packet(self, packet):
         # Extract sequence number (last 16 bits of the packet)
        seq_num = int(packet[-16:], 2)
        data = packet[:-16]  # Extract data part of the packet

        if seq_num == self.expected_seq_num:
            # Packet is in order, process it
            self.packet_list.append(data)
            self.logger.info(f"Reciever: packet {seq_num} received")
            # Send acknowledgment for the expected packet
            self.ack_queue.put(seq_num)
            # Move to next expected sequence number
            self.expected_seq_num += 1
            return True
        else:
            # Packet is out of order, resend last ack for last correctly received packet
            last_ack = self.expected_seq_num - 1
            self.ack_queue.put(last_ack)
            self.logger.info(f"Reciever: packet {seq_num} received out of order")
            return False

    
    def write_to_file(self):
        # Convert binary data to characters and write to output file
        with open(self.output_file, 'w') as file:
            for packet in self.packet_list:
                # Each packet's data is 8-bit ASCII binary chunks
                text = ''.join(chr(int(packet[i:i + 8], 2)) for i in range(0, len(packet), 8))
                file.write(text)

    def run(self):
        # Main loop to listen for packets and process them
        while True:
            try:
                # Wait for packets from the sender
                packet = self.send_queue.get(timeout=1)
                if packet is None:
                    # None packet signals end of transmission
                    break
                else:
                    self.process_packet(packet)
            except Exception as e:
                continue

        # Write all received and ordered packets to output file
        self.write_to_file()
        #debugging
        self.logger.info("Receiver: Data successfully written to the file.")
