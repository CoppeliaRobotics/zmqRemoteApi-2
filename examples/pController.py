# Make sure to have CoppeliaSim V4.11 (or later) running.
# Do not launch simulation, but run this script

import math
import sim
from sim.zmqremoteapi import ZMQRemoteAPI

rapi = ZMQRemoteAPI()

done = False
jointAngle = 0.0
maxForce = 100.0

def moveToAngle(targetAngle):
    global jointAngle
    while abs(jointAngle - targetAngle) > 0.1 * math.pi / 180:
        vel = computeTargetVelocity(jointAngle, targetAngle)
        joint.targetVelocity = math.fabs(vel)
        joint.dynamics.targetForce = maxForce * math.fabs(vel) / vel
        sim.self.step()
        jointAngle = joint.joint.position

def computeTargetVelocity(jointAngle, targetAngle):
    dynStepSize = 0.005
    velUpperLimit = 360 * math.pi / 180
    PID_P = 0.1
    errorValue = targetAngle - jointAngle
    sinAngle = math.sin(errorValue)
    cosAngle = math.cos(errorValue)
    errorValue = math.atan2(sinAngle, cosAngle)
    ctrl = errorValue * PID_P

    # Calculate the velocity needed to reach the position
    # in one dynamic time step:
    velocity = ctrl / dynStepSize
    if velocity > velUpperLimit:
        velocity = velUpperLimit

    if velocity < -velUpperLimit:
        velocity = -velUpperLimit

    return velocity

def s_thread():
    # note: the thread section is also serviced when simulation is not running, unlike most other callback functions!
    global done

    jointAngle = joint.joint.position
    joint.targetVelocity = 360 * math.pi / 180

    moveToAngle(45 * math.pi / 180)
    moveToAngle(90 * math.pi / 180)
    moveToAngle(-89 * math.pi / 180)  # no -90, to avoid passing below
    moveToAngle(0 * math.pi / 180)
    sim.scene.simulation.stop()
    done = True

sim.app.loadScene(sim.app.paths.scenes + '/messaging/pControllerViaRemoteApi.ttt')
joint = sim.self.getObject('/Cuboid[0]/joint')
sim.self.setStepping(True) # run the thread section synchronously with CoppeliaSim
sim.scene.simulation.start()

# Register the thread always *last*
rapi.registerCallback('sysCall_thread', s_thread, True)

while not done:
    rapi.spinSome(1.0) # let remaining calls/commands be serviced
