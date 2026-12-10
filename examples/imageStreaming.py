# Make sure to have CoppeliaSim V4.11 (or later) running.
# Do not launch simulation, but run this script

import numpy as np
import matplotlib
matplotlib.use('TkAgg')
import matplotlib.pyplot as plt

import sim
from sim.zmqremoteapi import ZMQRemoteAPI

class ImageStreamDisplay:
    def __init__(self, resolution):
        plt.ion()
        self.fig, self.ax = plt.subplots()
        self.im_display = self.ax.imshow(
            np.zeros((resolution[1], resolution[0], 3), dtype=np.uint8),
            interpolation='nearest')          # no animated=True
        self.fig.canvas.draw()
        plt.show(block=False)

    def displayUpdated(self, rgbBuffer, resolution):
        img_data = np.frombuffer(rgbBuffer, dtype=np.uint8).reshape(
            resolution[1], resolution[0], 3)
        img_data = img_data[::-1, :, :]
        self.im_display.set_data(img_data)
        self.fig.canvas.draw_idle()
        self.fig.canvas.flush_events()
        plt.pause(0.01)

print('Program started')

rapi = ZMQRemoteAPI()
sim.Object._callMethod = rapi.call      # also done automatically by the first client

app = sim.app
scene = sim.scene

app.loadScene(app.paths.scenes + '/messaging/synchronousImageTransmissionViaRemoteApi.ttt')

visionSensor = scene.getObject('/VisionSensor')

resolution = visionSensor.resolution
display = ImageStreamDisplay(resolution)

scene.simulation.start()

while scene.simulation.state != sim.simulationState.running:
    pass

while scene.simulation.time < 60:
    image, resolution = visionSensor.getImage()
    display.displayUpdated(image, resolution)

scene.simulation.stop()
rapi.cleanup()
print('Program ended')