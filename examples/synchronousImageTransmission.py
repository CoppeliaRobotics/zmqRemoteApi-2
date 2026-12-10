# Make sure to have CoppeliaSim V4.11 (or later) running.
# Do not launch simulation, but run this script

import sim
from sim.zmqremoteapi import ZMQRemoteAPI

print('Program started')

rapi = ZMQRemoteAPI()

def s_sensing():
    # this runs synchronously with to CoppeliaSim
    passiveVisionSensor.image = visionSensor.image

rapi.registerCallback('sysCall_sensing', s_sensing, True)
sim.app.loadScene(sim.app.paths.scenes + '/messaging/synchronousImageTransmissionViaRemoteApi.ttt')
visionSensor = sim.self.getObject('/VisionSensor')
passiveVisionSensor = sim.self.getObject('/PassiveVisionSensor')

sim.scene.simulation.start()
while sim.scene.simulation.state != sim.simulationState.running:
    rapi.spinSome(0.01)

while sim.scene.simulation.time < 60:
    rapi.spinSome(0.01)

sim.scene.simulation.stop()
rapi.spinSome(1.0)
rapi.cleanup()
print('Program ended')